"""Create payments and outbox tables.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-12 19:40:00
"""

from collections.abc import Sequence

import sqlalchemy
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial_schema"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "payments",
        sqlalchemy.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sqlalchemy.Column("amount", sqlalchemy.Numeric(precision=18, scale=2), nullable=False),
        sqlalchemy.Column("currency", sqlalchemy.String(length=3), nullable=False),
        sqlalchemy.Column(
            "description",
            sqlalchemy.Text(),
            server_default=sqlalchemy.text("''"),
            nullable=False,
        ),
        sqlalchemy.Column(
            "metadata",
            postgresql.JSONB(astext_type=sqlalchemy.Text()),
            server_default=sqlalchemy.text("'{}'::jsonb"),
            nullable=False,
        ),
        sqlalchemy.Column(
            "status",
            sqlalchemy.String(length=16),
            server_default=sqlalchemy.text("'pending'"),
            nullable=False,
        ),
        sqlalchemy.Column("idempotency_key", sqlalchemy.String(length=255), nullable=False),
        sqlalchemy.Column("request_hash", sqlalchemy.String(length=64), nullable=False),
        sqlalchemy.Column("webhook_url", sqlalchemy.Text(), nullable=False),
        sqlalchemy.Column(
            "created_at",
            sqlalchemy.DateTime(timezone=True),
            server_default=sqlalchemy.text("now()"),
            nullable=False,
        ),
        sqlalchemy.Column("processed_at", sqlalchemy.DateTime(timezone=True), nullable=True),
        sqlalchemy.CheckConstraint("amount > 0", name=op.f("ck_payments_amount_positive")),
        sqlalchemy.CheckConstraint(
            "currency IN ('RUB', 'USD', 'EUR')",
            name=op.f("ck_payments_currency_allowed"),
        ),
        sqlalchemy.CheckConstraint(
            "status IN ('pending', 'succeeded', 'failed')",
            name=op.f("ck_payments_status_allowed"),
        ),
        sqlalchemy.PrimaryKeyConstraint("id", name=op.f("pk_payments")),
        sqlalchemy.UniqueConstraint(
            "idempotency_key",
            name=op.f("uq_payments_idempotency_key"),
        ),
    )

    op.create_table(
        "outbox",
        sqlalchemy.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sqlalchemy.Column("aggregate_id", postgresql.UUID(as_uuid=True), nullable=False),
        sqlalchemy.Column("event_type", sqlalchemy.String(length=64), nullable=False),
        sqlalchemy.Column(
            "payload",
            postgresql.JSONB(astext_type=sqlalchemy.Text()),
            nullable=False,
        ),
        sqlalchemy.Column(
            "created_at",
            sqlalchemy.DateTime(timezone=True),
            server_default=sqlalchemy.text("now()"),
            nullable=False,
        ),
        sqlalchemy.Column("published_at", sqlalchemy.DateTime(timezone=True), nullable=True),
        sqlalchemy.ForeignKeyConstraint(
            ["aggregate_id"],
            ["payments.id"],
            name=op.f("fk_outbox_aggregate_id_payments"),
            ondelete="CASCADE",
        ),
        sqlalchemy.PrimaryKeyConstraint("id", name=op.f("pk_outbox")),
    )
    op.create_index(
        "ix_outbox_unpublished",
        "outbox",
        ["created_at"],
        unique=False,
        postgresql_where=sqlalchemy.text("published_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index(
        "ix_outbox_unpublished",
        table_name="outbox",
        postgresql_where=sqlalchemy.text("published_at IS NULL"),
    )
    op.drop_table("outbox")
    op.drop_table("payments")
