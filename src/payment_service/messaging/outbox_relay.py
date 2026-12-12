import asyncio
import contextlib
import logging
import signal
from datetime import UTC, datetime
from uuid import UUID

from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.core.config import Settings, get_settings
from payment_service.core.logging import configure_logging
from payment_service.db.session import create_database_engine, create_session_factory
from payment_service.messaging.broker import create_rabbit_broker
from payment_service.messaging.topology import (
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_ROUTING_KEY,
    declare_messaging_topology,
)
from payment_service.repositories.outbox_repository import OutboxRepository

logger = logging.getLogger(__name__)


class OutboxRelay:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        broker: RabbitBroker,
        batch_size: int = 50,
        poll_interval_seconds: float = 0.5,
    ) -> None:
        self._session_factory = session_factory
        self._broker = broker
        self._batch_size = batch_size
        self._poll_interval_seconds = poll_interval_seconds
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        self._stop_event.set()

    async def process_batch(self) -> int:
        async with self._session_factory() as database_session:
            outbox_repository = OutboxRepository(database_session)
            unpublished_events = await outbox_repository.acquire_unpublished_batch(
                batch_size=self._batch_size,
            )
            if not unpublished_events:
                return 0

            published_event_ids: list[UUID] = []
            publish_failure: Exception | None = None

            for outbox_event in unpublished_events:
                try:
                    await self._broker.publish(
                        message=outbox_event.payload,
                        exchange=PAYMENTS_EXCHANGE,
                        routing_key=PAYMENTS_NEW_ROUTING_KEY,
                        persist=True,
                        message_id=str(outbox_event.id),
                        headers={"x-event-type": outbox_event.event_type},
                    )
                    published_event_ids.append(outbox_event.id)
                except Exception as exception:
                    publish_failure = exception
                    break

            if published_event_ids:
                await outbox_repository.mark_published(
                    event_ids=published_event_ids,
                    published_at=datetime.now(tz=UTC),
                )
                await database_session.commit()
            else:
                await database_session.rollback()

            if publish_failure is not None:
                raise publish_failure

            return len(published_event_ids)

    async def run(self) -> None:
        logger.info(
            "Starting outbox relay worker (batch_size=%d, poll_interval_seconds=%.2f)",
            self._batch_size,
            self._poll_interval_seconds,
        )
        while not self._stop_event.is_set():
            try:
                published_count = await self.process_batch()
            except Exception:
                logger.exception("Failed to process outbox batch; retrying after poll interval.")
                published_count = 0

            if published_count == self._batch_size and not self._stop_event.is_set():
                await asyncio.sleep(0)
                continue

            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self._poll_interval_seconds,
                )

        logger.info("Outbox relay worker stopped gracefully.")


async def run_outbox_relay_worker(settings: Settings | None = None) -> None:
    resolved_settings = settings if settings is not None else get_settings()
    configure_logging(resolved_settings.log_level)

    database_engine = create_database_engine(resolved_settings.database_url)
    session_factory = create_session_factory(database_engine)
    broker = create_rabbit_broker(resolved_settings.rabbitmq_url)

    outbox_relay = OutboxRelay(
        session_factory=session_factory,
        broker=broker,
        batch_size=resolved_settings.outbox_batch_size,
        poll_interval_seconds=resolved_settings.outbox_poll_interval_seconds,
    )

    running_loop = asyncio.get_running_loop()
    for handled_signal in (signal.SIGINT, signal.SIGTERM):
        running_loop.add_signal_handler(handled_signal, outbox_relay.request_stop)

    try:
        async with broker:
            await declare_messaging_topology(broker=broker, settings=resolved_settings)
            await outbox_relay.run()
    finally:
        await database_engine.dispose()


if __name__ == "__main__":
    asyncio.run(run_outbox_relay_worker())
