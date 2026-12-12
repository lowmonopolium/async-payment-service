from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.db.models import (
    OutboxEvent,
    OutboxEventType,
    Payment,
    PaymentCurrency,
    PaymentStatus,
)
from payment_service.repositories import OutboxRepository, PaymentRepository


def build_payment(
    *,
    amount: Decimal = Decimal("1500.75"),
    currency: str = PaymentCurrency.RUB.value,
    description: str = "Order #42 payment",
    payment_metadata: dict[str, Any] | None = None,
    status: str = PaymentStatus.PENDING.value,
    idempotency_key: str | None = None,
    request_hash: str = "a" * 64,
    webhook_url: str = "https://merchant.example.com/webhooks/payments",
) -> Payment:
    return Payment(
        amount=amount,
        currency=currency,
        description=description,
        payment_metadata=payment_metadata if payment_metadata is not None else {"order_id": "42"},
        status=status,
        idempotency_key=idempotency_key or f"idem-{uuid4()}",
        request_hash=request_hash,
        webhook_url=webhook_url,
    )


async def test_alembic_migration_creates_partial_unpublished_outbox_index(
    database_session: AsyncSession,
) -> None:
    index_definition = await database_session.scalar(
        text(
            """
            SELECT indexdef
            FROM pg_indexes
            WHERE tablename = 'outbox' AND indexname = 'ix_outbox_unpublished'
            """
        )
    )

    assert index_definition is not None
    assert "WHERE (published_at IS NULL)" in index_definition


async def test_atomic_creation_and_lookup_of_payment_and_outbox_event(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    idempotency_key = f"idem-{uuid4()}"

    async with session_factory() as write_session:
        payment_repository = PaymentRepository(write_session)
        outbox_repository = OutboxRepository(write_session)

        payment = await payment_repository.create(
            build_payment(
                amount=Decimal("2499.99"),
                currency=PaymentCurrency.USD.value,
                payment_metadata={"customer_id": "cust-100", "attempt": 1},
                idempotency_key=idempotency_key,
            )
        )
        outbox_event = await outbox_repository.create(
            OutboxEvent(
                aggregate_id=payment.id,
                event_type=OutboxEventType.PAYMENT_CREATED.value,
                payload={"payment_id": str(payment.id)},
            )
        )
        await write_session.commit()

    async with session_factory() as read_session:
        payment_repository = PaymentRepository(read_session)

        fetched_by_id = await payment_repository.get_by_id(payment.id)
        fetched_by_key = await payment_repository.get_by_idempotency_key(idempotency_key)

        assert fetched_by_id is not None
        assert fetched_by_key is not None
        assert fetched_by_id.id == fetched_by_key.id == payment.id
        assert fetched_by_id.amount == Decimal("2499.99")
        assert fetched_by_id.currency == PaymentCurrency.USD.value
        assert fetched_by_id.status == PaymentStatus.PENDING.value
        assert fetched_by_id.payment_metadata == {"customer_id": "cust-100", "attempt": 1}
        assert fetched_by_id.created_at.tzinfo is not None
        assert fetched_by_id.processed_at is None

        stored_outbox_event = await read_session.get(OutboxEvent, outbox_event.id)
        assert stored_outbox_event is not None
        assert stored_outbox_event.aggregate_id == payment.id
        assert stored_outbox_event.published_at is None


async def test_duplicate_idempotency_key_raises_integrity_error_and_recovers_after_rollback(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    shared_idempotency_key = f"idem-{uuid4()}"

    async with session_factory() as first_session:
        first_repository = PaymentRepository(first_session)
        original_payment = await first_repository.create(
            build_payment(idempotency_key=shared_idempotency_key)
        )
        await first_session.commit()

    async with session_factory() as second_session:
        second_repository = PaymentRepository(second_session)
        with pytest.raises(IntegrityError):
            await second_repository.create(
                build_payment(
                    amount=Decimal("9999.00"),
                    idempotency_key=shared_idempotency_key,
                )
            )

        await second_session.rollback()

        existing_payment = await second_repository.get_by_idempotency_key(shared_idempotency_key)
        assert existing_payment is not None
        assert existing_payment.id == original_payment.id
        assert existing_payment.amount == Decimal("1500.75")


@pytest.mark.parametrize(
    ("invalid_overrides"),
    [
        {"amount": Decimal("0.00")},
        {"amount": Decimal("-50.00")},
        {"currency": "GBP"},
        {"status": "cancelled"},
    ],
)
async def test_database_check_constraints_reject_invalid_payment_values(
    database_session: AsyncSession,
    invalid_overrides: dict[str, Any],
) -> None:
    payment_repository = PaymentRepository(database_session)

    with pytest.raises(IntegrityError):
        await payment_repository.create(build_payment(**invalid_overrides))

    await database_session.rollback()


async def test_mark_processed_if_pending_transitions_once_and_ignores_subsequent_updates(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as setup_session:
        setup_repository = PaymentRepository(setup_session)
        payment = await setup_repository.create(build_payment())
        await setup_session.commit()

    first_processed_at = datetime.now(tz=UTC)
    second_processed_at = first_processed_at + timedelta(seconds=30)

    async with session_factory() as first_update_session:
        first_repository = PaymentRepository(first_update_session)
        loaded_before_update = await first_repository.get_by_id(payment.id, for_update=True)
        assert loaded_before_update is not None
        assert loaded_before_update.status == PaymentStatus.PENDING.value

        transitioned_payment = await first_repository.mark_processed_if_pending(
            payment_id=payment.id,
            new_status=PaymentStatus.SUCCEEDED,
            processed_at=first_processed_at,
        )
        await first_update_session.commit()

        assert transitioned_payment is not None
        assert transitioned_payment.status == PaymentStatus.SUCCEEDED.value
        assert transitioned_payment.processed_at == first_processed_at

    async with session_factory() as second_update_session:
        second_repository = PaymentRepository(second_update_session)
        duplicate_transition = await second_repository.mark_processed_if_pending(
            payment_id=payment.id,
            new_status=PaymentStatus.FAILED,
            processed_at=second_processed_at,
        )
        await second_update_session.commit()
        assert duplicate_transition is None

        persisted_payment = await second_repository.get_by_id(payment.id)
        assert persisted_payment is not None
        assert persisted_payment.status == PaymentStatus.SUCCEEDED.value
        assert persisted_payment.processed_at == first_processed_at


async def test_outbox_acquire_unpublished_batch_respects_fifo_and_skip_locked(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    base_timestamp = datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC)

    async with session_factory() as seed_session:
        payment_repository = PaymentRepository(seed_session)
        outbox_repository = OutboxRepository(seed_session)

        payment = await payment_repository.create(build_payment())
        first_event = await outbox_repository.create(
            OutboxEvent(
                aggregate_id=payment.id,
                event_type=OutboxEventType.PAYMENT_CREATED.value,
                payload={"sequence": 1},
                created_at=base_timestamp,
            )
        )
        second_event = await outbox_repository.create(
            OutboxEvent(
                aggregate_id=payment.id,
                event_type=OutboxEventType.PAYMENT_CREATED.value,
                payload={"sequence": 2},
                created_at=base_timestamp + timedelta(seconds=1),
            )
        )
        third_event = await outbox_repository.create(
            OutboxEvent(
                aggregate_id=payment.id,
                event_type=OutboxEventType.PAYMENT_CREATED.value,
                payload={"sequence": 3},
                created_at=base_timestamp + timedelta(seconds=2),
            )
        )
        await outbox_repository.create(
            OutboxEvent(
                aggregate_id=payment.id,
                event_type=OutboxEventType.PAYMENT_CREATED.value,
                payload={"sequence": 4},
                created_at=base_timestamp - timedelta(seconds=10),
                published_at=base_timestamp,
            )
        )
        await seed_session.commit()

    published_timestamp = datetime.now(tz=UTC)

    async with (
        session_factory() as first_worker_session,
        session_factory() as second_worker_session,
    ):
        first_worker_repository = OutboxRepository(first_worker_session)
        second_worker_repository = OutboxRepository(second_worker_session)

        first_worker_batch = await first_worker_repository.acquire_unpublished_batch(batch_size=2)
        assert [event.id for event in first_worker_batch] == [first_event.id, second_event.id]

        second_worker_batch = await second_worker_repository.acquire_unpublished_batch(batch_size=2)
        assert [event.id for event in second_worker_batch] == [third_event.id]

        await first_worker_repository.mark_published(
            event_ids=[event.id for event in first_worker_batch],
            published_at=published_timestamp,
        )
        await first_worker_session.commit()
        await second_worker_session.rollback()

    async with session_factory() as verification_session:
        verification_repository = OutboxRepository(verification_session)
        remaining_batch = await verification_repository.acquire_unpublished_batch(batch_size=10)
        assert [event.id for event in remaining_batch] == [third_event.id]

        await verification_repository.mark_published(event_ids=[], published_at=published_timestamp)
        await verification_repository.mark_published(
            event_ids=[third_event.id],
            published_at=published_timestamp,
        )
        await verification_session.commit()

    async with session_factory() as final_session:
        final_repository = OutboxRepository(final_session)
        assert await final_repository.acquire_unpublished_batch(batch_size=10) == []


async def test_deleting_payment_cascades_to_outbox_events(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        payment_repository = PaymentRepository(session)
        outbox_repository = OutboxRepository(session)

        payment = await payment_repository.create(build_payment())
        outbox_event = await outbox_repository.create(
            OutboxEvent(
                aggregate_id=payment.id,
                event_type=OutboxEventType.PAYMENT_CREATED.value,
                payload={"payment_id": str(payment.id)},
            )
        )
        await session.commit()

        await session.execute(delete(Payment).where(Payment.id == payment.id))
        await session.commit()

        remaining_outbox_event = await session.scalar(
            select(OutboxEvent).where(OutboxEvent.id == outbox_event.id)
        )
        assert remaining_outbox_event is None
