from datetime import datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.db.models.payment import Payment, PaymentStatus


class PaymentRepository:
    def __init__(self, database_session: AsyncSession) -> None:
        self._database_session = database_session

    async def create(self, payment: Payment) -> Payment:
        self._database_session.add(payment)
        await self._database_session.flush()
        return payment

    async def get_by_id(
        self,
        payment_id: UUID,
        *,
        for_update: bool = False,
    ) -> Payment | None:
        statement = select(Payment).where(Payment.id == payment_id)
        if for_update:
            statement = statement.with_for_update()
        result = await self._database_session.execute(statement)
        return result.scalar_one_or_none()

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        statement = select(Payment).where(Payment.idempotency_key == idempotency_key)
        result = await self._database_session.execute(statement)
        return result.scalar_one_or_none()

    async def mark_processed_if_pending(
        self,
        payment_id: UUID,
        new_status: PaymentStatus,
        processed_at: datetime,
    ) -> Payment | None:
        statement = (
            update(Payment)
            .where(
                Payment.id == payment_id,
                Payment.status == PaymentStatus.PENDING.value,
            )
            .values(
                status=new_status.value,
                processed_at=processed_at,
            )
            .returning(Payment)
            .execution_options(populate_existing=True)
        )
        result = await self._database_session.execute(statement)
        return result.scalar_one_or_none()
