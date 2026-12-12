import logging
from typing import Any

import httpx

from payment_service.core.exceptions import WebhookDeliveryError
from payment_service.db.models.payment import Payment

logger = logging.getLogger(__name__)


def build_webhook_payload(payment: Payment) -> dict[str, Any]:
    return {
        "payment_id": str(payment.id),
        "amount": str(payment.amount),
        "currency": payment.currency,
        "description": payment.description,
        "metadata": payment.payment_metadata,
        "status": payment.status,
        "created_at": payment.created_at.isoformat(),
        "processed_at": (
            payment.processed_at.isoformat() if payment.processed_at is not None else None
        ),
    }


class WebhookSender:
    def __init__(self, http_client: httpx.AsyncClient) -> None:
        self._http_client = http_client

    async def send_payment_webhook(self, payment: Payment) -> None:
        payload = build_webhook_payload(payment)
        try:
            webhook_response = await self._http_client.post(
                payment.webhook_url,
                json=payload,
            )
        except httpx.TimeoutException as timeout_error:
            raise WebhookDeliveryError(
                webhook_url=payment.webhook_url,
                reason=f"Request timed out: {timeout_error}",
            ) from timeout_error
        except httpx.HTTPError as http_error:
            raise WebhookDeliveryError(
                webhook_url=payment.webhook_url,
                reason=f"HTTP transport error: {http_error}",
            ) from http_error

        if not webhook_response.is_success:
            raise WebhookDeliveryError(
                webhook_url=payment.webhook_url,
                reason=f"Received unexpected HTTP status {webhook_response.status_code}",
                status_code=webhook_response.status_code,
            )

        logger.info(
            "Delivered webhook for payment %s to %s (status_code=%d)",
            payment.id,
            payment.webhook_url,
            webhook_response.status_code,
        )
