import asyncio
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import httpx
from faststream.rabbit import RabbitBroker
from pydantic import HttpUrl
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.api.schemas.payment import CreatePaymentRequest
from payment_service.core.config import Settings
from payment_service.db.models.payment import Payment, PaymentCurrency, PaymentStatus
from payment_service.messaging.broker import create_rabbit_broker
from payment_service.messaging.consumer import (
    EVENT_TYPE_HEADER,
    FAILURE_REASON_HEADER,
    RETRY_COUNT_HEADER,
    PaymentConsumer,
    register_payment_consumer,
)
from payment_service.messaging.outbox_relay import OutboxRelay
from payment_service.messaging.topology import (
    PAYMENTS_DEAD_LETTER_QUEUE,
    PAYMENTS_NEW_QUEUE,
    declare_messaging_topology,
)
from payment_service.services.payment_gateway import PaymentGatewayEmulator
from payment_service.services.payment_service import PaymentService
from payment_service.services.webhook_sender import WebhookSender


class CountingPaymentGateway(PaymentGatewayEmulator):
    def __init__(self, success_rate: float) -> None:
        super().__init__(
            min_delay_seconds=0.01,
            max_delay_seconds=0.02,
            success_rate=success_rate,
        )
        self.invocation_count = 0

    async def process_payment(
        self,
        payment_id: UUID,
        amount: Decimal,
        currency: str,
    ) -> PaymentStatus:
        self.invocation_count += 1
        return await super().process_payment(
            payment_id=payment_id,
            amount=amount,
            currency=currency,
        )


def build_payment_request(description: str) -> CreatePaymentRequest:
    return CreatePaymentRequest(
        amount=Decimal("2499.90"),
        currency=PaymentCurrency.RUB,
        description=description,
        metadata={"source": "integration-test"},
        webhook_url=HttpUrl("https://merchant.example.com/webhooks/payments"),
    )


@asynccontextmanager
async def running_consumer_broker(
    *,
    test_rabbitmq_settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    payment_gateway: PaymentGatewayEmulator,
    webhook_handler: Callable[[httpx.Request], httpx.Response],
) -> AsyncIterator[RabbitBroker]:
    consumer_broker = create_rabbit_broker(test_rabbitmq_settings.rabbitmq_url)
    transport = httpx.MockTransport(webhook_handler)

    async with httpx.AsyncClient(transport=transport, timeout=2.0) as http_client:
        webhook_sender = WebhookSender(http_client=http_client)
        payment_consumer = PaymentConsumer(
            session_factory=session_factory,
            broker=consumer_broker,
            payment_gateway=payment_gateway,
            webhook_sender=webhook_sender,
            max_retry_attempts=test_rabbitmq_settings.retry_max_attempts,
        )
        register_payment_consumer(broker=consumer_broker, payment_consumer=payment_consumer)

        await consumer_broker.connect()
        await declare_messaging_topology(
            broker=consumer_broker,
            settings=test_rabbitmq_settings,
        )
        await consumer_broker.start()
        try:
            yield consumer_broker
        finally:
            await consumer_broker.stop()


async def test_consumer_processes_payment_succeeds_and_delivers_webhook(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
    test_rabbitmq_settings: Settings,
) -> None:
    webhook_received_event = asyncio.Event()
    delivered_payloads: list[dict[str, Any]] = []

    def webhook_handler(request: httpx.Request) -> httpx.Response:
        delivered_payloads.append(json.loads(request.content.decode("utf-8")))
        webhook_received_event.set()
        return httpx.Response(status_code=200, json={"ok": True})

    counting_gateway = CountingPaymentGateway(success_rate=1.0)

    async with session_factory() as setup_session:
        payment_service = PaymentService(setup_session)
        created_payment = await payment_service.create_payment(
            idempotency_key=f"idem-consumer-ok-{uuid4()}",
            payment_request=build_payment_request("Successful payment"),
        )

    outbox_relay = OutboxRelay(session_factory=session_factory, broker=rabbit_broker)

    async with running_consumer_broker(
        test_rabbitmq_settings=test_rabbitmq_settings,
        session_factory=session_factory,
        payment_gateway=counting_gateway,
        webhook_handler=webhook_handler,
    ):
        published_count = await outbox_relay.process_batch()
        assert published_count == 1
        await asyncio.wait_for(webhook_received_event.wait(), timeout=5.0)
        await asyncio.sleep(0.1)

    assert counting_gateway.invocation_count == 1
    assert len(delivered_payloads) == 1
    assert delivered_payloads[0]["payment_id"] == str(created_payment.id)
    assert delivered_payloads[0]["status"] == PaymentStatus.SUCCEEDED.value
    assert delivered_payloads[0]["amount"] == "2499.90"
    assert delivered_payloads[0]["processed_at"] is not None

    async with session_factory() as verification_session:
        stored_payment = await verification_session.get(Payment, created_payment.id)
        assert stored_payment is not None
        assert stored_payment.status == PaymentStatus.SUCCEEDED.value
        assert stored_payment.processed_at is not None

    dead_letter_queue = await rabbit_broker.declare_queue(PAYMENTS_DEAD_LETTER_QUEUE)
    assert await dead_letter_queue.get(fail=False) is None


async def test_consumer_marks_failed_gateway_payment_and_delivers_failed_webhook(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
    test_rabbitmq_settings: Settings,
) -> None:
    webhook_received_event = asyncio.Event()
    delivered_payloads: list[dict[str, Any]] = []

    def webhook_handler(request: httpx.Request) -> httpx.Response:
        delivered_payloads.append(json.loads(request.content.decode("utf-8")))
        webhook_received_event.set()
        return httpx.Response(status_code=202)

    failing_gateway = CountingPaymentGateway(success_rate=0.0)

    async with session_factory() as setup_session:
        payment_service = PaymentService(setup_session)
        created_payment = await payment_service.create_payment(
            idempotency_key=f"idem-consumer-fail-{uuid4()}",
            payment_request=build_payment_request("Declined card payment"),
        )

    outbox_relay = OutboxRelay(session_factory=session_factory, broker=rabbit_broker)

    async with running_consumer_broker(
        test_rabbitmq_settings=test_rabbitmq_settings,
        session_factory=session_factory,
        payment_gateway=failing_gateway,
        webhook_handler=webhook_handler,
    ):
        await outbox_relay.process_batch()
        await asyncio.wait_for(webhook_received_event.wait(), timeout=5.0)
        await asyncio.sleep(0.1)

    assert failing_gateway.invocation_count == 1
    assert len(delivered_payloads) == 1
    assert delivered_payloads[0]["status"] == PaymentStatus.FAILED.value

    async with session_factory() as verification_session:
        stored_payment = await verification_session.get(Payment, created_payment.id)
        assert stored_payment is not None
        assert stored_payment.status == PaymentStatus.FAILED.value
        assert stored_payment.processed_at is not None


async def test_consumer_recovers_after_transient_webhook_failures_without_duplicate_gateway_call(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
    test_rabbitmq_settings: Settings,
) -> None:
    webhook_succeeded_event = asyncio.Event()
    webhook_attempt_count = 0

    def flaky_webhook_handler(request: httpx.Request) -> httpx.Response:
        nonlocal webhook_attempt_count
        del request
        webhook_attempt_count += 1
        if webhook_attempt_count < 3:
            return httpx.Response(status_code=502, text="Bad Gateway")
        webhook_succeeded_event.set()
        return httpx.Response(status_code=200, json={"ok": True})

    counting_gateway = CountingPaymentGateway(success_rate=1.0)

    async with session_factory() as setup_session:
        payment_service = PaymentService(setup_session)
        await payment_service.create_payment(
            idempotency_key=f"idem-consumer-flaky-{uuid4()}",
            payment_request=build_payment_request("Flaky merchant webhook"),
        )

    outbox_relay = OutboxRelay(session_factory=session_factory, broker=rabbit_broker)

    async with running_consumer_broker(
        test_rabbitmq_settings=test_rabbitmq_settings,
        session_factory=session_factory,
        payment_gateway=counting_gateway,
        webhook_handler=flaky_webhook_handler,
    ):
        await outbox_relay.process_batch()
        await asyncio.wait_for(webhook_succeeded_event.wait(), timeout=10.0)
        await asyncio.sleep(0.1)

    assert webhook_attempt_count == 3
    assert counting_gateway.invocation_count == 1

    dead_letter_queue = await rabbit_broker.declare_queue(PAYMENTS_DEAD_LETTER_QUEUE)
    assert await dead_letter_queue.get(fail=False) is None


async def test_consumer_exhausts_three_retry_queues_and_routes_message_to_dlq(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
    test_rabbitmq_settings: Settings,
) -> None:
    webhook_attempt_count = 0

    def broken_webhook_handler(request: httpx.Request) -> httpx.Response:
        nonlocal webhook_attempt_count
        del request
        webhook_attempt_count += 1
        return httpx.Response(status_code=500, text="Internal Server Error")

    counting_gateway = CountingPaymentGateway(success_rate=1.0)

    async with session_factory() as setup_session:
        payment_service = PaymentService(setup_session)
        created_payment = await payment_service.create_payment(
            idempotency_key=f"idem-consumer-dlq-{uuid4()}",
            payment_request=build_payment_request("Always failing merchant webhook"),
        )

    outbox_relay = OutboxRelay(session_factory=session_factory, broker=rabbit_broker)
    dead_letter_queue = await rabbit_broker.declare_queue(PAYMENTS_DEAD_LETTER_QUEUE)

    async with running_consumer_broker(
        test_rabbitmq_settings=test_rabbitmq_settings,
        session_factory=session_factory,
        payment_gateway=counting_gateway,
        webhook_handler=broken_webhook_handler,
    ):
        await outbox_relay.process_batch()

        dead_letter_message = None
        for _ in range(80):
            dead_letter_message = await dead_letter_queue.get(fail=False)
            if dead_letter_message is not None:
                break
            await asyncio.sleep(0.1)

    assert dead_letter_message is not None
    dead_letter_payload = json.loads(dead_letter_message.body.decode("utf-8"))
    assert dead_letter_payload == {"payment_id": str(created_payment.id)}
    assert dead_letter_message.headers.get(RETRY_COUNT_HEADER) == 3
    assert dead_letter_message.headers.get(EVENT_TYPE_HEADER) == "payment.created"
    failure_reason = str(dead_letter_message.headers.get(FAILURE_REASON_HEADER, ""))
    assert "500" in failure_reason
    await dead_letter_message.ack()

    assert webhook_attempt_count == 4
    assert counting_gateway.invocation_count == 1

    payments_new_queue = await rabbit_broker.declare_queue(PAYMENTS_NEW_QUEUE)
    assert await payments_new_queue.get(fail=False) is None

    async with session_factory() as verification_session:
        stored_payment = await verification_session.get(Payment, created_payment.id)
        assert stored_payment is not None
        assert stored_payment.status == PaymentStatus.SUCCEEDED.value
        assert stored_payment.processed_at is not None
