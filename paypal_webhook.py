"""Standalone PayPal webhook module for an existing Discord bot.

This module exposes a FastAPI application that can be imported by an already
running project or launched independently with Uvicorn.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse


logger = logging.getLogger(__name__)

SUPPORTED_EVENTS = {
    "PAYMENT.CAPTURE.COMPLETED",
    "PAYMENT.CAPTURE.REFUNDED",
    "INVOICING.INVOICE.PAID",
    "CUSTOMER.DISPUTE.CREATED",
}

PROCESSING_GRACE_PERIOD = timedelta(minutes=15)
DEFAULT_STATE_FILE = Path(__file__).with_name("paypal_webhook_events.json")
_state_lock = asyncio.Lock()


@dataclass(slots=True)
class PayPalWebhookConfig:
    paypal_client_id: str = ""
    paypal_secret: str = ""
    paypal_webhook_id: str = ""
    paypal_mode: str = "sandbox"
    verify_signature: bool = True
    state_file: Path = DEFAULT_STATE_FILE
    discord_webhook_url: str = ""
    host: str = "0.0.0.0"
    port: int = 8081
    request_timeout_seconds: float = 20.0


def load_config() -> PayPalWebhookConfig:
    """Load runtime configuration from environment variables."""

    return PayPalWebhookConfig(
        paypal_client_id=os.getenv("PAYPAL_CLIENT_ID", "").strip(),
        paypal_secret=os.getenv("PAYPAL_SECRET", "").strip(),
        paypal_webhook_id=os.getenv("PAYPAL_WEBHOOK_ID", "").strip(),
        paypal_mode=os.getenv("PAYPAL_MODE", "sandbox").strip().lower() or "sandbox",
        verify_signature=_env_bool("PAYPAL_VERIFY_SIGNATURE", True),
        state_file=Path(os.getenv("PAYPAL_STATE_FILE", str(DEFAULT_STATE_FILE))).expanduser(),
        discord_webhook_url=os.getenv("DISCORD_WEBHOOK_URL", "").strip(),
        host=os.getenv("PAYPAL_WEBHOOK_HOST", "0.0.0.0").strip() or "0.0.0.0",
        port=_env_int("PAYPAL_WEBHOOK_PORT", 8081),
        request_timeout_seconds=float(os.getenv("PAYPAL_REQUEST_TIMEOUT", "20").strip() or "20"),
    )


def create_app(config: PayPalWebhookConfig | None = None) -> FastAPI:
    """Create the FastAPI app without binding it to any Discord bot client."""

    config = config or load_config()
    app = FastAPI(title="PayPal Webhook", version="1.0.0")
    app.state.paypal_config = config

    @app.get("/health")
    async def health() -> JSONResponse:
        return JSONResponse({"status": "ok", "service": "paypal-webhook"})

    @app.post("/paypal/webhook")
    async def paypal_webhook(request: Request) -> JSONResponse:
        try:
            payload = await _parse_json_body(request)
        except ValueError as exc:
            return JSONResponse(
                {"status": "error", "detail": str(exc)},
                status_code=status.HTTP_400_BAD_REQUEST,
            )

        event_id = str(payload.get("id") or "").strip()
        event_type = str(payload.get("event_type") or payload.get("eventType") or "").strip()

        if not event_id:
            return JSONResponse(
                {"status": "error", "detail": "missing event id"},
                status_code=status.HTTP_400_BAD_REQUEST,
            )

        if not event_type:
            return JSONResponse(
                {"status": "error", "detail": "missing event type"},
                status_code=status.HTTP_400_BAD_REQUEST,
            )

        if event_type not in SUPPORTED_EVENTS:
            logger.info("Ignored unsupported PayPal event type: %s", event_type)
            return JSONResponse({"status": "ignored", "reason": "unsupported_event", "event_type": event_type})

        if await _event_is_duplicate(config.state_file, event_id):
            return JSONResponse({"status": "ignored", "reason": "duplicate_event", "event_id": event_id})

        await _mark_event_state(
            config.state_file,
            event_id,
            {
                "status": "processing",
                "event_type": event_type,
                "saved_at": _now_utc_iso(),
            },
        )

        try:
            if config.verify_signature:
                await _verify_paypal_signature(request, payload, config)

            message = build_discord_message(payload)
            await send_to_discord(
                message,
                webhook_url=config.discord_webhook_url,
                timeout_seconds=config.request_timeout_seconds,
            )
        except Exception as exc:
            logger.exception("Failed to process PayPal webhook %s", event_id)
            await _clear_event_state(config.state_file, event_id, failed_reason=str(exc))
            return JSONResponse(
                {"status": "error", "detail": "webhook processing failed", "event_id": event_id},
                status_code=status.HTTP_502_BAD_GATEWAY,
            )

        await _mark_event_state(
            config.state_file,
            event_id,
            {
                "status": "processed",
                "event_type": event_type,
                "processed_at": _now_utc_iso(),
            },
        )
        return JSONResponse({"status": "ok", "event_id": event_id, "event_type": event_type})

    return app


async def send_to_discord(
    message: str,
    *,
    webhook_url: str | None = None,
    timeout_seconds: float = 20.0,
    username: str | None = None,
) -> None:
    """Send a plain text message to Discord using a webhook."""

    resolved_webhook_url = (webhook_url or os.getenv("DISCORD_WEBHOOK_URL", "")).strip()
    if not resolved_webhook_url:
        raise RuntimeError("DISCORD_WEBHOOK_URL is not configured")

    payload: dict[str, Any] = {"content": message, "allowed_mentions": {"parse": []}}
    if username:
        payload["username"] = username

    async with httpx.AsyncClient(timeout=timeout_seconds) as client:
        response = await client.post(resolved_webhook_url, json=payload)
        if response.status_code >= 400:
            raise RuntimeError(f"Discord webhook returned {response.status_code}")


def build_discord_message(event: dict[str, Any]) -> str:
    """Format the PayPal event into a Discord-friendly message."""

    event_type = str(event.get("event_type") or event.get("eventType") or "UNKNOWN")
    event_id = str(event.get("id") or "N/A")
    create_time = str(event.get("create_time") or event.get("createTime") or "N/A")
    resource = event.get("resource") if isinstance(event.get("resource"), dict) else {}

    if event_type == "PAYMENT.CAPTURE.COMPLETED":
        title = "PayPal payment captured"
        lines = [
            f"Event ID: {event_id}",
            f"Capture ID: {str(resource.get('id') or 'N/A')}",
            f"Status: {str(resource.get('status') or 'N/A')}",
            f"Amount: {_extract_amount(resource)}",
            f"Payer email: {_extract_email(resource)}",
            f"Created at: {create_time}",
        ]
    elif event_type == "PAYMENT.CAPTURE.REFUNDED":
        title = "PayPal payment refunded"
        lines = [
            f"Event ID: {event_id}",
            f"Capture/Refund ID: {str(resource.get('id') or 'N/A')}",
            f"Status: {str(resource.get('status') or 'N/A')}",
            f"Refund amount: {_extract_amount(resource)}",
            f"Payer email: {_extract_email(resource)}",
            f"Created at: {create_time}",
        ]
    elif event_type == "INVOICING.INVOICE.PAID":
        title = "PayPal invoice paid"
        lines = [
            f"Event ID: {event_id}",
            f"Invoice ID: {_extract_invoice_id(resource)}",
            f"Invoice number: {_extract_invoice_number(resource)}",
            f"Status: {str(resource.get('status') or 'N/A')}",
            f"Amount paid: {_extract_invoice_amount(resource)}",
            f"Payer email: {_extract_email(resource)}",
            f"Created at: {create_time}",
        ]
    else:
        title = "PayPal dispute created"
        lines = [
            f"Event ID: {event_id}",
            f"Dispute ID: {str(resource.get('id') or 'N/A')}",
            f"Status: {str(resource.get('status') or 'N/A')}",
            f"Reason: {_extract_dispute_reason(resource)}",
            f"Amount: {_extract_dispute_amount(resource)}",
            f"Created at: {create_time}",
        ]

    return "\n".join([title, *lines])


def run_server(config: PayPalWebhookConfig | None = None) -> None:
    """Run the FastAPI app with Uvicorn without touching any Discord bot code."""

    import uvicorn

    config = config or load_config()
    uvicorn.run(
        create_app(config),
        host=config.host,
        port=config.port,
        log_level=os.getenv("PAYPAL_WEBHOOK_LOG_LEVEL", "info"),
    )


async def _parse_json_body(request: Request) -> dict[str, Any]:
    try:
        payload = await request.json()
    except Exception as exc:
        raise ValueError("invalid json payload") from exc

    if not isinstance(payload, dict):
        raise ValueError("invalid payload type")

    return payload


async def _verify_paypal_signature(request: Request, payload: dict[str, Any], config: PayPalWebhookConfig) -> None:
    if not config.paypal_client_id or not config.paypal_secret or not config.paypal_webhook_id:
        raise RuntimeError("PayPal signature verification is enabled but credentials are missing")

    base_url = "https://api-m.sandbox.paypal.com" if config.paypal_mode == "sandbox" else "https://api-m.paypal.com"

    async with httpx.AsyncClient(timeout=config.request_timeout_seconds) as client:
        token = await _fetch_paypal_access_token(client, base_url, config.paypal_client_id, config.paypal_secret)
        is_valid = await _verify_webhook_signature(
            client,
            base_url,
            token,
            config.paypal_webhook_id,
            payload,
            request.headers,
        )

    if not is_valid:
        raise RuntimeError("invalid PayPal webhook signature")


async def _fetch_paypal_access_token(
    client: httpx.AsyncClient,
    base_url: str,
    client_id: str,
    secret: str,
) -> str:
    auth = base64.b64encode(f"{client_id}:{secret}".encode("utf-8")).decode("ascii")
    response = await client.post(
        f"{base_url}/v1/oauth2/token",
        headers={
            "Authorization": f"Basic {auth}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        content="grant_type=client_credentials",
    )
    response.raise_for_status()
    data = response.json()
    token = str(data.get("access_token") or "").strip()
    if not token:
        raise RuntimeError("PayPal access token not returned")
    return token


async def _verify_webhook_signature(
    client: httpx.AsyncClient,
    base_url: str,
    access_token: str,
    webhook_id: str,
    event_payload: dict[str, Any],
    headers: Any,
) -> bool:
    header_lookup = {str(key).lower(): value for key, value in headers.items()}
    verification_body = {
        "auth_algo": header_lookup.get("paypal-auth-algo"),
        "cert_url": header_lookup.get("paypal-cert-url"),
        "transmission_id": header_lookup.get("paypal-transmission-id"),
        "transmission_sig": header_lookup.get("paypal-transmission-sig"),
        "transmission_time": header_lookup.get("paypal-transmission-time"),
        "webhook_id": webhook_id,
        "webhook_event": event_payload,
    }

    response = await client.post(
        f"{base_url}/v1/notifications/verify-webhook-signature",
        headers={"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"},
        json=verification_body,
    )
    response.raise_for_status()
    data = response.json()
    return str(data.get("verification_status") or "").upper() == "SUCCESS"


async def _event_is_duplicate(state_file: Path, event_id: str) -> bool:
    async with _state_lock:
        state = _load_state(state_file)
        current = state.get(event_id)
        if not isinstance(current, dict):
            return False

        status_value = str(current.get("status") or "").lower()
        if status_value == "processed":
            return True

        if status_value == "processing":
            saved_at = str(current.get("saved_at") or "")
            if saved_at:
                try:
                    saved_dt = datetime.fromisoformat(saved_at)
                except Exception:
                    return True

                if datetime.now(timezone.utc) - saved_dt < PROCESSING_GRACE_PERIOD:
                    return True

        return False


async def _mark_event_state(state_file: Path, event_id: str, data: dict[str, Any]) -> None:
    async with _state_lock:
        state = _load_state(state_file)
        state[event_id] = data
        _write_state(state_file, state)


async def _clear_event_state(state_file: Path, event_id: str, failed_reason: str | None = None) -> None:
    async with _state_lock:
        state = _load_state(state_file)
        if failed_reason:
            state[event_id] = {
                "status": "failed",
                "failed_at": _now_utc_iso(),
                "reason": failed_reason,
            }
        else:
            state.pop(event_id, None)
        _write_state(state_file, state)


def _load_state(state_file: Path) -> dict[str, Any]:
    if not state_file.exists():
        return {}

    try:
        with state_file.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except Exception:
        return {}

    return data if isinstance(data, dict) else {}


def _write_state(state_file: Path, data: dict[str, Any]) -> None:
    state_file.parent.mkdir(parents=True, exist_ok=True)
    with state_file.open("w", encoding="utf-8") as handle:
        json.dump(data, handle, indent=2, ensure_ascii=False)


def _extract_email(resource: dict[str, Any]) -> str:
    payer = resource.get("payer")
    if isinstance(payer, dict):
        email = payer.get("email_address") or payer.get("email")
        if email:
            return str(email)

    billing_info = resource.get("billing_info")
    if isinstance(billing_info, dict):
        last_payment = billing_info.get("last_payment")
        if isinstance(last_payment, dict):
            payer = last_payment.get("payer")
            if isinstance(payer, dict):
                email = payer.get("email_address") or payer.get("email")
                if email:
                    return str(email)

    return "N/A"


def _extract_invoice_id(resource: dict[str, Any]) -> str:
    return str(resource.get("id") or resource.get("invoice_id") or "N/A")


def _extract_invoice_number(resource: dict[str, Any]) -> str:
    detail = resource.get("detail")
    if isinstance(detail, dict):
        invoice_number = detail.get("invoice_number")
        if invoice_number:
            return str(invoice_number)

    invoice_number = resource.get("invoice_number")
    return str(invoice_number or "N/A")


def _extract_amount(resource: dict[str, Any]) -> str:
    amount = _find_amount_dict(resource, "amount", "gross_amount", "net_amount", "refund_amount")
    return _format_amount(amount)


def _extract_invoice_amount(resource: dict[str, Any]) -> str:
    detail = resource.get("detail") if isinstance(resource.get("detail"), dict) else {}
    amount = _find_amount_dict(detail, "amount", "gross_amount", "net_amount")
    if amount:
        return _format_amount(amount)

    summary = resource.get("summary") if isinstance(resource.get("summary"), dict) else {}
    amount = _find_amount_dict(summary, "amount", "gross_amount", "net_amount")
    return _format_amount(amount)


def _extract_dispute_reason(resource: dict[str, Any]) -> str:
    reason = resource.get("reason") or resource.get("reason_code")
    return str(reason or "N/A")


def _extract_dispute_amount(resource: dict[str, Any]) -> str:
    amount = _find_amount_dict(resource, "dispute_amount", "amount")
    return _format_amount(amount)


def _find_amount_dict(resource: dict[str, Any], *candidates: str) -> dict[str, Any] | None:
    if not isinstance(resource, dict):
        return None

    for candidate in candidates:
        value = resource.get(candidate)
        if isinstance(value, dict):
            return value

    if "value" in resource or "currency_code" in resource:
        return resource

    return None


def _format_amount(amount: dict[str, Any] | None) -> str:
    if not isinstance(amount, dict):
        return "N/A"

    value = amount.get("value")
    currency = amount.get("currency_code")

    if value is None and currency is None:
        gross_amount = amount.get("gross_amount")
        if isinstance(gross_amount, dict):
            value = gross_amount.get("value")
            currency = gross_amount.get("currency_code")

    if value is None and currency is None:
        return "N/A"

    parts = [str(value or "N/A")]
    if currency:
        parts.append(str(currency))
    return " ".join(parts)


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw_value = os.getenv(name, "").strip()
    if not raw_value:
        return default
    try:
        return int(raw_value)
    except ValueError:
        return default


def _now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


app = create_app()


__all__ = [
    "SUPPORTED_EVENTS",
    "PayPalWebhookConfig",
    "app",
    "build_discord_message",
    "create_app",
    "load_config",
    "run_server",
    "send_to_discord",
]