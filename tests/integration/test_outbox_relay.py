import asyncio
import json
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import uuid4

import aio_pika
import pytest
from faststream.rabbit import RabbitBroker
from pydantic import HttpUrl
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.api.schemas.payment import CreatePaymentRequest
from payment_service.db.models.outbox import OutboxEvent, OutboxEventType
from payment_service.db.models.payment import Payment, PaymentCurrency, PaymentStatus
from payment_service.messaging.outbox_relay import OutboxRelay
from payment_service.messaging.topology import PAYMENTS_NEW_QUEUE
from payment_service.repositories.outbox_repository import OutboxRepository
from payment_service.repositories.payment_repository import PaymentRepository
from payment_service.services.payment_service import PaymentService


def build_create_payment_request(order_number: int) -> CreatePaymentRequest:
    return CreatePaymentRequest(
        amount=Decimal("500.00") + Decimal(order_number),
        currency=PaymentCurrency.RUB,
        description=f"Order #{order_number}",
        metadata={"order_number": order_number},
        webhook_url=HttpUrl("https://merchant.example.com/webhooks/payments"),
    )


async def test_outbox_relay_publishes_persistent_messages_to_rabbitmq_and_marks_published(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
) -> None:
    async with session_factory() as setup_session:
        payment_service = PaymentService(setup_session)
        first_payment = await payment_service.create_payment(
            idempotency_key=f"idem-relay-1-{uuid4()}",
            payment_request=build_create_payment_request(1),
        )
        second_payment = await payment_service.create_payment(
            idempotency_key=f"idem-relay-2-{uuid4()}",
            payment_request=build_create_payment_request(2),
        )

    outbox_relay = OutboxRelay(
        session_factory=session_factory,
        broker=rabbit_broker,
        batch_size=10,
    )

    published_count = await outbox_relay.process_batch()
    assert published_count == 2

    second_pass_count = await outbox_relay.process_batch()
    assert second_pass_count == 0

    async with session_factory() as verification_session:
        stored_events = list(
            (
                await verification_session.scalars(
                    select(OutboxEvent).order_by(OutboxEvent.created_at.asc())
                )
            ).all()
        )
        assert len(stored_events) == 2
        assert all(event.published_at is not None for event in stored_events)

    payments_new_queue = await rabbit_broker.declare_queue(PAYMENTS_NEW_QUEUE)
    first_incoming_message = await payments_new_queue.get(fail=False)
    second_incoming_message = await payments_new_queue.get(fail=False)
    third_incoming_message = await payments_new_queue.get(fail=False)

    assert first_incoming_message is not None
    assert second_incoming_message is not None
    assert third_incoming_message is None

    assert json.loads(first_incoming_message.body.decode("utf-8")) == {
        "payment_id": str(first_payment.id)
    }
    assert json.loads(second_incoming_message.body.decode("utf-8")) == {
        "payment_id": str(second_payment.id)
    }
    assert first_incoming_message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    assert first_incoming_message.headers.get("x-event-type") == OutboxEventType.PAYMENT_CREATED
    assert first_incoming_message.message_id == str(stored_events[0].id)

    await first_incoming_message.ack()
    await second_incoming_message.ack()


async def test_outbox_relay_commits_partial_batch_progress_when_publish_fails_mid_batch(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as setup_session:
        payment_repository = PaymentRepository(setup_session)
        outbox_repository = OutboxRepository(setup_session)

        payment = await payment_repository.create(
            Payment(
                amount=Decimal("1000.00"),
                currency=PaymentCurrency.EUR.value,
                description="Partial failure test",
                payment_metadata={},
                status=PaymentStatus.PENDING.value,
                idempotency_key=f"idem-partial-{uuid4()}",
                request_hash="b" * 64,
                webhook_url="https://merchant.example.com/webhooks/payments",
            )
        )
        created_events = [
            await outbox_repository.create(
                OutboxEvent(
                    aggregate_id=payment.id,
                    event_type=OutboxEventType.PAYMENT_CREATED.value,
                    payload={"payment_id": str(payment.id), "index": index},
                )
            )
            for index in range(3)
        ]
        await setup_session.commit()

    failing_broker = AsyncMock(spec=RabbitBroker)
    failing_broker.publish.side_effect = [
        None,
        None,
        RuntimeError("Simulated broker outage on third message"),
    ]

    outbox_relay = OutboxRelay(
        session_factory=session_factory,
        broker=failing_broker,
        batch_size=10,
    )

    with pytest.raises(RuntimeError, match="Simulated broker outage"):
        await outbox_relay.process_batch()

    async with session_factory() as verification_session:
        first_event = await verification_session.get(OutboxEvent, created_events[0].id)
        second_event = await verification_session.get(OutboxEvent, created_events[1].id)
        third_event = await verification_session.get(OutboxEvent, created_events[2].id)

        assert first_event is not None and first_event.published_at is not None
        assert second_event is not None and second_event.published_at is not None
        assert third_event is not None and third_event.published_at is None


async def test_concurrent_outbox_relay_workers_do_not_duplicate_published_messages(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
    test_rabbitmq_settings: object,
) -> None:
    del test_rabbitmq_settings
    expected_payment_ids: set[str] = set()

    async with session_factory() as setup_session:
        payment_service = PaymentService(setup_session)
        for index in range(6):
            payment = await payment_service.create_payment(
                idempotency_key=f"idem-concurrent-relay-{index}-{uuid4()}",
                payment_request=build_create_payment_request(index + 1),
            )
            expected_payment_ids.add(str(payment.id))

    first_relay = OutboxRelay(
        session_factory=session_factory,
        broker=rabbit_broker,
        batch_size=3,
    )
    second_relay = OutboxRelay(
        session_factory=session_factory,
        broker=rabbit_broker,
        batch_size=3,
    )

    first_count, second_count = await asyncio.gather(
        first_relay.process_batch(),
        second_relay.process_batch(),
    )
    assert first_count + second_count == 6

    payments_new_queue = await rabbit_broker.declare_queue(PAYMENTS_NEW_QUEUE)
    delivered_payment_ids: list[str] = []
    while True:
        incoming_message = await payments_new_queue.get(fail=False)
        if incoming_message is None:
            break
        payload = json.loads(incoming_message.body.decode("utf-8"))
        delivered_payment_ids.append(payload["payment_id"])
        await incoming_message.ack()

    assert len(delivered_payment_ids) == 6
    assert set(delivered_payment_ids) == expected_payment_ids
