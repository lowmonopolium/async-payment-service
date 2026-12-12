import json
import random
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from faststream.rabbit import RabbitBroker
from faststream.rabbit.message import RabbitMessage as IncomingRabbitMessage
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.core.exceptions import WebhookDeliveryError
from payment_service.db.models.payment import Payment, PaymentCurrency, PaymentStatus
from payment_service.messaging.consumer import (
    EVENT_TYPE_HEADER,
    FAILURE_REASON_HEADER,
    RETRY_COUNT_HEADER,
    PaymentConsumer,
    extract_retry_count,
)
from payment_service.messaging.topology import (
    PAYMENTS_DEAD_LETTER_EXCHANGE,
    PAYMENTS_DEAD_LETTER_ROUTING_KEY,
    PAYMENTS_RETRY_EXCHANGE,
)
from payment_service.services.payment_gateway import PaymentGatewayEmulator
from payment_service.services.webhook_sender import WebhookSender


def build_sample_payment(
    *,
    payment_id: UUID | None = None,
    status: PaymentStatus = PaymentStatus.SUCCEEDED,
) -> Payment:
    created_timestamp = datetime(2026, 12, 12, 18, 0, 0, tzinfo=UTC)
    processed_timestamp = (
        datetime(2026, 12, 12, 18, 0, 3, tzinfo=UTC) if status != PaymentStatus.PENDING else None
    )
    return Payment(
        id=payment_id or uuid4(),
        amount=Decimal("1250.50"),
        currency=PaymentCurrency.RUB.value,
        description="Subscription renewal",
        payment_metadata={"subscription_id": "sub-42"},
        status=status.value,
        idempotency_key=f"idem-{uuid4()}",
        request_hash="a" * 64,
        webhook_url="https://merchant.example.com/webhooks/payment",
        created_at=created_timestamp,
        processed_at=processed_timestamp,
    )


def build_fake_rabbit_message(
    *,
    decoded_body: Any,
    headers: dict[str, Any] | None = None,
    message_id: str | None = None,
) -> AsyncMock:
    message_mock = AsyncMock(spec=IncomingRabbitMessage)
    message_mock.headers = headers if headers is not None else {}
    message_mock.message_id = message_id or str(uuid4())
    message_mock.decode.return_value = decoded_body
    return message_mock


def test_payment_gateway_emulator_validates_configuration() -> None:
    with pytest.raises(ValueError, match="min_delay_seconds"):
        PaymentGatewayEmulator(min_delay_seconds=-0.1, max_delay_seconds=1.0)

    with pytest.raises(ValueError, match="max_delay_seconds"):
        PaymentGatewayEmulator(min_delay_seconds=3.0, max_delay_seconds=2.0)

    with pytest.raises(ValueError, match="success_rate"):
        PaymentGatewayEmulator(min_delay_seconds=0.0, max_delay_seconds=0.0, success_rate=1.2)


async def test_payment_gateway_emulator_returns_configured_outcomes_and_distribution() -> None:
    always_succeed_gateway = PaymentGatewayEmulator(
        min_delay_seconds=0.0,
        max_delay_seconds=0.0,
        success_rate=1.0,
    )
    always_fail_gateway = PaymentGatewayEmulator(
        min_delay_seconds=0.0,
        max_delay_seconds=0.0,
        success_rate=0.0,
    )

    assert (
        await always_succeed_gateway.process_payment(uuid4(), Decimal("10.00"), "USD")
        == PaymentStatus.SUCCEEDED
    )
    assert (
        await always_fail_gateway.process_payment(uuid4(), Decimal("10.00"), "USD")
        == PaymentStatus.FAILED
    )

    seeded_gateway = PaymentGatewayEmulator(
        min_delay_seconds=0.0,
        max_delay_seconds=0.0,
        success_rate=0.9,
        random_generator=random.Random(12345),
    )
    outcomes = [
        await seeded_gateway.process_payment(uuid4(), Decimal("100.00"), "RUB") for _ in range(200)
    ]
    succeeded_count = sum(1 for outcome in outcomes if outcome == PaymentStatus.SUCCEEDED)
    failed_count = sum(1 for outcome in outcomes if outcome == PaymentStatus.FAILED)

    assert 165 <= succeeded_count <= 195
    assert 5 <= failed_count <= 35


async def test_webhook_sender_delivers_payload_on_2xx_and_raises_on_failures() -> None:
    payment = build_sample_payment(status=PaymentStatus.SUCCEEDED)
    captured_requests: list[httpx.Request] = []

    def successful_handler(request: httpx.Request) -> httpx.Response:
        captured_requests.append(request)
        return httpx.Response(status_code=200, json={"received": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(successful_handler)) as http_client:
        webhook_sender = WebhookSender(http_client=http_client)
        await webhook_sender.send_payment_webhook(payment)

    assert len(captured_requests) == 1
    sent_request = captured_requests[0]
    assert sent_request.method == "POST"
    assert str(sent_request.url) == payment.webhook_url
    sent_json = json.loads(sent_request.content.decode("utf-8"))
    assert sent_json == {
        "payment_id": str(payment.id),
        "amount": "1250.50",
        "currency": "RUB",
        "description": "Subscription renewal",
        "metadata": {"subscription_id": "sub-42"},
        "status": "succeeded",
        "created_at": "2026-12-12T18:00:00+00:00",
        "processed_at": "2026-12-12T18:00:03+00:00",
    }

    def server_error_handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(status_code=503, text="Service Unavailable")

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(server_error_handler)
    ) as error_client:
        failing_sender = WebhookSender(http_client=error_client)
        with pytest.raises(WebhookDeliveryError) as error_info:
            await failing_sender.send_payment_webhook(payment)
        assert error_info.value.status_code == 503

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("Simulated webhook read timeout", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(timeout_handler)) as timeout_client:
        timeout_sender = WebhookSender(http_client=timeout_client)
        with pytest.raises(WebhookDeliveryError, match="timed out") as timeout_error_info:
            await timeout_sender.send_payment_webhook(payment)
        assert timeout_error_info.value.status_code is None


def test_extract_retry_count_handles_diverse_header_values() -> None:
    assert extract_retry_count({}) == 0
    assert extract_retry_count({RETRY_COUNT_HEADER: None}) == 0
    assert extract_retry_count({RETRY_COUNT_HEADER: 2}) == 2
    assert extract_retry_count({RETRY_COUNT_HEADER: "3"}) == 3
    assert extract_retry_count({RETRY_COUNT_HEADER: b"1"}) == 1
    assert extract_retry_count({RETRY_COUNT_HEADER: -5}) == 0
    assert extract_retry_count({RETRY_COUNT_HEADER: True}) == 0
    assert extract_retry_count({RETRY_COUNT_HEADER: "not-a-number"}) == 0


@pytest.mark.parametrize(
    ("incoming_retry_count", "expected_routing_key", "expected_next_count"),
    [
        (0, "payments.retry.1", 1),
        (1, "payments.retry.2", 2),
        (2, "payments.retry.3", 3),
    ],
)
async def test_payment_consumer_schedules_progressive_retries_without_rerunning_gateway(
    incoming_retry_count: int,
    expected_routing_key: str,
    expected_next_count: int,
) -> None:
    already_processed_payment = build_sample_payment(status=PaymentStatus.SUCCEEDED)

    session_factory_mock = AsyncMock(spec=async_sessionmaker[AsyncSession])
    broker_mock = AsyncMock(spec=RabbitBroker)
    gateway_mock = AsyncMock(spec=PaymentGatewayEmulator)
    webhook_sender_mock = AsyncMock(spec=WebhookSender)
    webhook_sender_mock.send_payment_webhook.side_effect = WebhookDeliveryError(
        webhook_url=already_processed_payment.webhook_url,
        reason="Received unexpected HTTP status 502",
        status_code=502,
    )

    consumer = PaymentConsumer(
        session_factory=session_factory_mock,
        broker=broker_mock,
        payment_gateway=gateway_mock,
        webhook_sender=webhook_sender_mock,
        max_retry_attempts=3,
    )
    consumer._resolve_processed_payment = AsyncMock(  # type: ignore[method-assign]
        return_value=already_processed_payment
    )

    incoming_message = build_fake_rabbit_message(
        decoded_body={"payment_id": str(already_processed_payment.id)},
        headers={
            EVENT_TYPE_HEADER: "payment.created",
            RETRY_COUNT_HEADER: incoming_retry_count,
        },
        message_id="msg-retry-test",
    )

    await consumer.process_message(incoming_message)

    gateway_mock.process_payment.assert_not_awaited()
    broker_mock.publish.assert_awaited_once_with(
        message={"payment_id": str(already_processed_payment.id)},
        exchange=PAYMENTS_RETRY_EXCHANGE,
        routing_key=expected_routing_key,
        persist=True,
        message_id="msg-retry-test",
        headers={
            RETRY_COUNT_HEADER: expected_next_count,
            EVENT_TYPE_HEADER: "payment.created",
        },
    )
    incoming_message.ack.assert_awaited_once()


async def test_payment_consumer_routes_to_dlq_after_max_retries_exhausted() -> None:
    already_processed_payment = build_sample_payment(status=PaymentStatus.FAILED)

    session_factory_mock = AsyncMock(spec=async_sessionmaker[AsyncSession])
    broker_mock = AsyncMock(spec=RabbitBroker)
    gateway_mock = AsyncMock(spec=PaymentGatewayEmulator)
    webhook_sender_mock = AsyncMock(spec=WebhookSender)
    webhook_sender_mock.send_payment_webhook.side_effect = WebhookDeliveryError(
        webhook_url=already_processed_payment.webhook_url,
        reason="Request timed out: ReadTimeout",
    )

    consumer = PaymentConsumer(
        session_factory=session_factory_mock,
        broker=broker_mock,
        payment_gateway=gateway_mock,
        webhook_sender=webhook_sender_mock,
        max_retry_attempts=3,
    )
    consumer._resolve_processed_payment = AsyncMock(  # type: ignore[method-assign]
        return_value=already_processed_payment
    )

    incoming_message = build_fake_rabbit_message(
        decoded_body={"payment_id": str(already_processed_payment.id)},
        headers={
            EVENT_TYPE_HEADER: "payment.created",
            RETRY_COUNT_HEADER: 3,
        },
        message_id="msg-dlq-test",
    )

    await consumer.process_message(incoming_message)

    gateway_mock.process_payment.assert_not_awaited()
    broker_mock.publish.assert_awaited_once_with(
        message={"payment_id": str(already_processed_payment.id)},
        exchange=PAYMENTS_DEAD_LETTER_EXCHANGE,
        routing_key=PAYMENTS_DEAD_LETTER_ROUTING_KEY,
        persist=True,
        message_id="msg-dlq-test",
        headers={
            RETRY_COUNT_HEADER: 3,
            EVENT_TYPE_HEADER: "payment.created",
            FAILURE_REASON_HEADER: "Request timed out: ReadTimeout",
        },
    )
    incoming_message.ack.assert_awaited_once()


async def test_payment_consumer_routes_invalid_payload_poison_message_directly_to_dlq() -> None:
    session_factory_mock = AsyncMock(spec=async_sessionmaker[AsyncSession])
    broker_mock = AsyncMock(spec=RabbitBroker)
    gateway_mock = AsyncMock(spec=PaymentGatewayEmulator)
    webhook_sender_mock = AsyncMock(spec=WebhookSender)

    consumer = PaymentConsumer(
        session_factory=session_factory_mock,
        broker=broker_mock,
        payment_gateway=gateway_mock,
        webhook_sender=webhook_sender_mock,
        max_retry_attempts=3,
    )

    poison_message = build_fake_rabbit_message(
        decoded_body=b"corrupted-non-json-body",
        headers={},
        message_id="msg-poison",
    )

    await consumer.process_message(poison_message)

    gateway_mock.process_payment.assert_not_awaited()
    webhook_sender_mock.send_payment_webhook.assert_not_awaited()
    broker_mock.publish.assert_awaited_once()
    publish_kwargs = broker_mock.publish.await_args.kwargs
    assert publish_kwargs["exchange"] == PAYMENTS_DEAD_LETTER_EXCHANGE
    assert publish_kwargs["routing_key"] == PAYMENTS_DEAD_LETTER_ROUTING_KEY
    assert publish_kwargs["message"] == {"raw_body": "corrupted-non-json-body"}
    assert "Invalid message payload" in publish_kwargs["headers"][FAILURE_REASON_HEADER]
    poison_message.ack.assert_awaited_once()
