import asyncio
from unittest.mock import AsyncMock

import pytest
from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.core.config import Settings
from payment_service.messaging.outbox_relay import OutboxRelay
from payment_service.messaging.topology import (
    PAYMENTS_DEAD_LETTER_EXCHANGE,
    PAYMENTS_DEAD_LETTER_QUEUE,
    PAYMENTS_EXCHANGE,
    PAYMENTS_EXCHANGE_NAME,
    PAYMENTS_NEW_QUEUE,
    PAYMENTS_NEW_ROUTING_KEY,
    PAYMENTS_RETRY_EXCHANGE,
    build_retry_queues,
    build_retry_routing_key,
    declare_messaging_topology,
)


def test_build_retry_routing_key_rejects_invalid_attempt_number() -> None:
    with pytest.raises(ValueError, match="attempt_number"):
        build_retry_routing_key(0)


def test_build_retry_queues_configures_ttl_and_dead_letter_routing() -> None:
    retry_queues = build_retry_queues((2, 4, 8))

    assert [queue.name for queue in retry_queues] == [
        "payments.retry.1",
        "payments.retry.2",
        "payments.retry.3",
    ]
    expected_ttls = [2000, 4000, 8000]

    for retry_queue, expected_ttl in zip(retry_queues, expected_ttls, strict=True):
        assert retry_queue.durable is True
        assert retry_queue.arguments is not None
        assert retry_queue.arguments["x-message-ttl"] == expected_ttl
        assert retry_queue.arguments["x-dead-letter-exchange"] == PAYMENTS_EXCHANGE_NAME
        assert retry_queue.arguments["x-dead-letter-routing-key"] == PAYMENTS_NEW_ROUTING_KEY


async def test_declare_messaging_topology_declares_and_binds_all_exchanges_and_queues() -> None:
    broker_mock = AsyncMock(spec=RabbitBroker)
    declared_exchanges: dict[str, AsyncMock] = {}
    declared_queues: dict[str, AsyncMock] = {}

    async def fake_declare_exchange(exchange_definition: object) -> AsyncMock:
        exchange_name = getattr(exchange_definition, "name")  # noqa: B009
        exchange_handle = AsyncMock(name=f"exchange:{exchange_name}")
        declared_exchanges[exchange_name] = exchange_handle
        return exchange_handle

    async def fake_declare_queue(queue_definition: object) -> AsyncMock:
        queue_name = getattr(queue_definition, "name")  # noqa: B009
        queue_handle = AsyncMock(name=f"queue:{queue_name}")
        declared_queues[queue_name] = queue_handle
        return queue_handle

    broker_mock.declare_exchange.side_effect = fake_declare_exchange
    broker_mock.declare_queue.side_effect = fake_declare_queue

    settings = Settings(_env_file=None)
    await declare_messaging_topology(broker=broker_mock, settings=settings)

    assert set(declared_exchanges.keys()) == {
        PAYMENTS_EXCHANGE.name,
        PAYMENTS_RETRY_EXCHANGE.name,
        PAYMENTS_DEAD_LETTER_EXCHANGE.name,
    }
    assert set(declared_queues.keys()) == {
        PAYMENTS_NEW_QUEUE.name,
        "payments.retry.1",
        "payments.retry.2",
        "payments.retry.3",
        PAYMENTS_DEAD_LETTER_QUEUE.name,
    }

    declared_queues["payments.new"].bind.assert_awaited_once_with(
        declared_exchanges["payments.exchange"],
        routing_key="payments.new",
    )
    declared_queues["payments.retry.1"].bind.assert_awaited_once_with(
        declared_exchanges["payments.retry.exchange"],
        routing_key="payments.retry.1",
    )
    declared_queues["payments.retry.2"].bind.assert_awaited_once_with(
        declared_exchanges["payments.retry.exchange"],
        routing_key="payments.retry.2",
    )
    declared_queues["payments.retry.3"].bind.assert_awaited_once_with(
        declared_exchanges["payments.retry.exchange"],
        routing_key="payments.retry.3",
    )
    declared_queues["payments.dlq"].bind.assert_awaited_once_with(
        declared_exchanges["payments.dlx"],
        routing_key="payments.dlq",
    )


async def test_outbox_relay_run_stops_immediately_on_request_stop_and_recovers_from_errors() -> (
    None
):
    session_factory_mock = AsyncMock(spec=async_sessionmaker[AsyncSession])
    broker_mock = AsyncMock(spec=RabbitBroker)

    relay = OutboxRelay(
        session_factory=session_factory_mock,
        broker=broker_mock,
        batch_size=10,
        poll_interval_seconds=60.0,
    )

    call_counter = 0

    async def fake_process_batch() -> int:
        nonlocal call_counter
        call_counter += 1
        if call_counter == 1:
            raise RuntimeError("Transient database or broker failure")
        relay.request_stop()
        return 0

    relay.process_batch = fake_process_batch  # type: ignore[method-assign]

    worker_task = asyncio.create_task(relay.run())
    await asyncio.sleep(0.05)
    relay.request_stop()
    await asyncio.wait_for(worker_task, timeout=1.0)

    assert call_counter >= 1
