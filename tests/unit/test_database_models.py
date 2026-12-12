from sqlalchemy import CheckConstraint, UniqueConstraint

from payment_service.db.base import Base
from payment_service.db.models import (
    OutboxEvent,
    OutboxEventType,
    Payment,
    PaymentCurrency,
    PaymentStatus,
)


def test_domain_enums_match_specification_values() -> None:
    assert {currency.value for currency in PaymentCurrency} == {"RUB", "USD", "EUR"}
    assert {status.value for status in PaymentStatus} == {"pending", "succeeded", "failed"}
    assert OutboxEventType.PAYMENT_CREATED.value == "payment.created"


def test_payments_table_metadata_and_constraints() -> None:
    payments_table = Base.metadata.tables[Payment.__tablename__]

    expected_columns = {
        "id",
        "amount",
        "currency",
        "description",
        "metadata",
        "status",
        "idempotency_key",
        "request_hash",
        "webhook_url",
        "created_at",
        "processed_at",
    }
    assert set(payments_table.columns.keys()) == expected_columns
    assert payments_table.columns["processed_at"].nullable is True
    assert payments_table.columns["idempotency_key"].nullable is False

    constraint_names = {
        constraint.name for constraint in payments_table.constraints if constraint.name is not None
    }
    assert "pk_payments" in constraint_names
    assert "uq_payments_idempotency_key" in constraint_names
    assert "ck_payments_amount_positive" in constraint_names
    assert "ck_payments_currency_allowed" in constraint_names
    assert "ck_payments_status_allowed" in constraint_names

    check_constraints = [
        constraint
        for constraint in payments_table.constraints
        if isinstance(constraint, CheckConstraint)
    ]
    assert len(check_constraints) == 3

    unique_constraints = [
        constraint
        for constraint in payments_table.constraints
        if isinstance(constraint, UniqueConstraint)
    ]
    assert len(unique_constraints) == 1


def test_outbox_table_metadata_foreign_key_and_partial_index() -> None:
    outbox_table = Base.metadata.tables[OutboxEvent.__tablename__]

    expected_columns = {
        "id",
        "aggregate_id",
        "event_type",
        "payload",
        "created_at",
        "published_at",
    }
    assert set(outbox_table.columns.keys()) == expected_columns
    assert outbox_table.columns["published_at"].nullable is True

    foreign_keys = list(outbox_table.columns["aggregate_id"].foreign_keys)
    assert len(foreign_keys) == 1
    assert foreign_keys[0].target_fullname == "payments.id"
    assert foreign_keys[0].ondelete == "CASCADE"

    unpublished_index = next(
        index for index in outbox_table.indexes if index.name == "ix_outbox_unpublished"
    )
    assert [column.name for column in unpublished_index.columns] == ["created_at"]
    where_clause = unpublished_index.dialect_options["postgresql"]["where"]
    assert str(where_clause) == "published_at IS NULL"
