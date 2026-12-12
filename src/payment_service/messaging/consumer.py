import asyncio
import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import httpx
from faststream import AckPolicy, FastStream
from faststream.rabbit import Channel, RabbitBroker, RabbitMessage
from faststream.rabbit.message import RabbitMessage as IncomingRabbitMessage
from pydantic import BaseModel, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.core.config import Settings, get_settings
from payment_service.core.exceptions import WebhookDeliveryError
from payment_service.core.logging import configure_logging
from payment_service.db.models.payment import Payment, PaymentStatus
from payment_service.db.session import create_database_engine, create_session_factory
from payment_service.messaging.broker import create_rabbit_broker
from payment_service.messaging.topology import (
    PAYMENTS_DEAD_LETTER_EXCHANGE,
    PAYMENTS_DEAD_LETTER_ROUTING_KEY,
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_QUEUE,
    PAYMENTS_RETRY_EXCHANGE,
    build_retry_routing_key,
    declare_messaging_topology,
)
from payment_service.repositories.payment_repository import PaymentRepository
from payment_service.services.payment_gateway import PaymentGatewayEmulator
from payment_service.services.webhook_sender import WebhookSender

logger = logging.getLogger(__name__)

EVENT_TYPE_HEADER = "x-event-type"
RETRY_COUNT_HEADER = "x-retry-count"
FAILURE_REASON_HEADER = "x-failure-reason"
DEFAULT_PREFETCH_COUNT = 10


class PaymentCreatedMessagePayload(BaseModel):
    payment_id: UUID


def extract_retry_count(headers: Mapping[str, Any]) -> int:
    raw_retry_count = headers.get(RETRY_COUNT_HEADER)
    if raw_retry_count is None or isinstance(raw_retry_count, bool):
        return 0
    if isinstance(raw_retry_count, int):
        return max(0, raw_retry_count)
    if isinstance(raw_retry_count, (str, bytes)):
        try:
            return max(0, int(raw_retry_count))
        except ValueError:
            return 0
    return 0


class PaymentConsumer:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        broker: RabbitBroker,
        payment_gateway: PaymentGatewayEmulator,
        webhook_sender: WebhookSender,
        max_retry_attempts: int = 3,
    ) -> None:
        if max_retry_attempts < 1:
            raise ValueError("max_retry_attempts must be greater than or equal to 1.")

        self._session_factory = session_factory
        self._broker = broker
        self._payment_gateway = payment_gateway
        self._webhook_sender = webhook_sender
        self._max_retry_attempts = max_retry_attempts

    async def process_message(self, message: IncomingRabbitMessage) -> None:
        retry_count = extract_retry_count(message.headers)
        decoded_body = await message.decode()

        try:
            parsed_payload = PaymentCreatedMessagePayload.model_validate(decoded_body)
        except ValidationError as validation_error:
            first_error_description = validation_error.errors()[0]["msg"]
            await self._publish_to_dead_letter_queue(
                message_payload=self._normalize_dead_letter_payload(decoded_body),
                source_message=message,
                retry_count=retry_count,
                failure_reason=f"Invalid message payload: {first_error_description}",
            )
            await message.ack()
            return

        resolved_payment = await self._resolve_processed_payment(parsed_payload.payment_id)
        if resolved_payment is None:
            await self._publish_to_dead_letter_queue(
                message_payload={"payment_id": str(parsed_payload.payment_id)},
                source_message=message,
                retry_count=retry_count,
                failure_reason=f"Payment '{parsed_payload.payment_id}' was not found.",
            )
            await message.ack()
            return

        try:
            await self._webhook_sender.send_payment_webhook(resolved_payment)
        except WebhookDeliveryError as webhook_error:
            await self._handle_webhook_delivery_failure(
                payment_id=resolved_payment.id,
                source_message=message,
                current_retry_count=retry_count,
                failure_reason=webhook_error.reason,
            )
            await message.ack()
            return

        await message.ack()

    async def _resolve_processed_payment(self, payment_id: UUID) -> Payment | None:
        async with self._session_factory() as database_session:
            payment_repository = PaymentRepository(database_session)
            existing_payment = await payment_repository.get_by_id(payment_id)

        if existing_payment is None:
            return None

        if existing_payment.status != PaymentStatus.PENDING.value:
            return existing_payment

        gateway_status = await self._payment_gateway.process_payment(
            payment_id=existing_payment.id,
            amount=existing_payment.amount,
            currency=existing_payment.currency,
        )

        async with self._session_factory() as database_session:
            payment_repository = PaymentRepository(database_session)
            updated_payment = await payment_repository.mark_processed_if_pending(
                payment_id=existing_payment.id,
                new_status=gateway_status,
                processed_at=datetime.now(tz=UTC),
            )
            if updated_payment is not None:
                await database_session.commit()
                return updated_payment

            return await payment_repository.get_by_id(existing_payment.id)

    async def _handle_webhook_delivery_failure(
        self,
        payment_id: UUID,
        source_message: IncomingRabbitMessage,
        current_retry_count: int,
        failure_reason: str,
    ) -> None:
        if current_retry_count < self._max_retry_attempts:
            next_attempt_number = current_retry_count + 1
            retry_routing_key = build_retry_routing_key(next_attempt_number)
            forwarded_headers = self._build_forwarded_headers(
                source_headers=source_message.headers,
                retry_count=next_attempt_number,
            )
            await self._broker.publish(
                message={"payment_id": str(payment_id)},
                exchange=PAYMENTS_RETRY_EXCHANGE,
                routing_key=retry_routing_key,
                persist=True,
                message_id=source_message.message_id,
                headers=forwarded_headers,
            )
            logger.warning(
                "Webhook delivery failed for payment %s (retry %d/%d): %s; scheduled via %s",
                payment_id,
                next_attempt_number,
                self._max_retry_attempts,
                failure_reason,
                retry_routing_key,
            )
            return

        await self._publish_to_dead_letter_queue(
            message_payload={"payment_id": str(payment_id)},
            source_message=source_message,
            retry_count=current_retry_count,
            failure_reason=failure_reason,
        )

    async def _publish_to_dead_letter_queue(
        self,
        message_payload: dict[str, Any],
        source_message: IncomingRabbitMessage,
        retry_count: int,
        failure_reason: str,
    ) -> None:
        forwarded_headers = self._build_forwarded_headers(
            source_headers=source_message.headers,
            retry_count=retry_count,
            failure_reason=failure_reason,
        )
        await self._broker.publish(
            message=message_payload,
            exchange=PAYMENTS_DEAD_LETTER_EXCHANGE,
            routing_key=PAYMENTS_DEAD_LETTER_ROUTING_KEY,
            persist=True,
            message_id=source_message.message_id,
            headers=forwarded_headers,
        )
        logger.error(
            "Routed message %s to dead-letter queue %s (retry_count=%d, reason=%s)",
            source_message.message_id,
            PAYMENTS_DEAD_LETTER_ROUTING_KEY,
            retry_count,
            failure_reason,
        )

    @staticmethod
    def _build_forwarded_headers(
        source_headers: Mapping[str, Any],
        retry_count: int,
        failure_reason: str | None = None,
    ) -> dict[str, Any]:
        headers: dict[str, Any] = {RETRY_COUNT_HEADER: retry_count}
        event_type = source_headers.get(EVENT_TYPE_HEADER)
        if isinstance(event_type, str):
            headers[EVENT_TYPE_HEADER] = event_type
        if failure_reason is not None:
            headers[FAILURE_REASON_HEADER] = failure_reason
        return headers

    @staticmethod
    def _normalize_dead_letter_payload(decoded_body: Any) -> dict[str, Any]:
        if isinstance(decoded_body, dict):
            return decoded_body
        if isinstance(decoded_body, bytes):
            return {"raw_body": decoded_body.decode("utf-8", errors="replace")}
        return {"raw_body": str(decoded_body)}


def register_payment_consumer(
    broker: RabbitBroker,
    payment_consumer: PaymentConsumer,
    prefetch_count: int = DEFAULT_PREFETCH_COUNT,
) -> None:
    @broker.subscriber(
        PAYMENTS_NEW_QUEUE,
        exchange=PAYMENTS_EXCHANGE,
        channel=Channel(prefetch_count=prefetch_count),
        ack_policy=AckPolicy.NACK_ON_ERROR,
    )
    async def consume_payment_created(message: RabbitMessage) -> None:
        await payment_consumer.process_message(message)


async def run_consumer_worker(settings: Settings | None = None) -> None:
    resolved_settings = settings if settings is not None else get_settings()
    configure_logging(resolved_settings.log_level)

    database_engine = create_database_engine(resolved_settings.database_url)
    session_factory = create_session_factory(database_engine)
    broker = create_rabbit_broker(resolved_settings.rabbitmq_url)
    effective_max_retries = min(
        resolved_settings.retry_max_attempts,
        len(resolved_settings.retry_delays_seconds),
    )

    async with httpx.AsyncClient(timeout=resolved_settings.webhook_timeout_seconds) as http_client:
        payment_gateway = PaymentGatewayEmulator(
            min_delay_seconds=resolved_settings.gateway_min_delay_seconds,
            max_delay_seconds=resolved_settings.gateway_max_delay_seconds,
            success_rate=resolved_settings.gateway_success_rate,
        )
        webhook_sender = WebhookSender(http_client=http_client)
        payment_consumer = PaymentConsumer(
            session_factory=session_factory,
            broker=broker,
            payment_gateway=payment_gateway,
            webhook_sender=webhook_sender,
            max_retry_attempts=effective_max_retries,
        )
        register_payment_consumer(broker=broker, payment_consumer=payment_consumer)

        async def initialize_topology() -> None:
            await broker.connect()
            await declare_messaging_topology(broker=broker, settings=resolved_settings)

        application = FastStream(
            broker,
            logger=logger,
            on_startup=[initialize_topology],
        )
        try:
            await application.run()
        finally:
            await database_engine.dispose()


if __name__ == "__main__":
    asyncio.run(run_consumer_worker())
