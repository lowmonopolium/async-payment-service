from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.db.models.outbox import OutboxEvent


class OutboxRepository:
    def __init__(self, database_session: AsyncSession) -> None:
        self._database_session = database_session

    async def create(self, outbox_event: OutboxEvent) -> OutboxEvent:
        self._database_session.add(outbox_event)
        await self._database_session.flush()
        return outbox_event

    async def acquire_unpublished_batch(self, batch_size: int) -> list[OutboxEvent]:
        statement = (
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.created_at.asc())
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
        result = await self._database_session.execute(statement)
        return list(result.scalars().all())

    async def mark_published(
        self,
        event_ids: Sequence[UUID],
        published_at: datetime,
    ) -> None:
        if not event_ids:
            return
        statement = (
            update(OutboxEvent)
            .where(OutboxEvent.id.in_(event_ids))
            .values(published_at=published_at)
        )
        await self._database_session.execute(statement)
