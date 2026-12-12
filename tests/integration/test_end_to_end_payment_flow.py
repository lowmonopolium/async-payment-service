import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

import httpx
from faststream.rabbit import RabbitBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.core.config import Settings
from payment_service.db.models.outbox import OutboxEvent
from payment_service.db.models.payment import PaymentStatus
from payment_service.main import create_application
from payment_service.messaging.broker import create_rabbit_broker
from payment_service.messaging.consumer import (
    FAILURE_REASON_HEADER,
    RETRY_COUNT_HEADER,
    PaymentConsumer,
    register_payment_consumer,
)
from payment_service.messaging.outbox_relay import OutboxRelay
from payment_service.messaging.topology import (
    PAYMENTS_DEAD_LETTER_QUEUE,
    declare_messaging_topology,
)
from payment_service.services.payment_gateway import PaymentGatewayEmulator
from payment_service.services.webhook_sender import WebhookSender

TEST_API_KEY = "e2e-secret-api-key"


@dataclass
class RecordedWebhookCall:
    path: str
    payload: dict[str, Any]


@dataclass
class LocalWebhookTestServer:
    base_url: str
    recorded_calls: list[RecordedWebhookCall] = field(default_factory=list)
    call_received_event: asyncio.Event = field(default_factory=asyncio.Event)

    async def wait_for_call_count(self, expected_count: int, timeout_seconds: float = 10.0) -> None:
        async with asyncio.timeout(timeout_seconds):
            while len(self.recorded_calls) < expected_count:
                self.call_received_event.clear()
                if len(self.recorded_calls) >= expected_count:
                    return
                await self.call_received_event.wait()


@asynccontextmanager
async def running_local_webhook_server() -> AsyncIterator[LocalWebhookTestServer]:
    webhook_state = LocalWebhookTestServer(base_url="")

    async def handle_client_connection(
        request_reader: asyncio.StreamReader,
        response_writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request_line_bytes = await request_reader.readline()
            if not request_line_bytes:
                return
            request_line = request_line_bytes.decode("latin-1").strip()
            request_parts = request_line.split(" ")
            request_path = request_parts[1] if len(request_parts) >= 2 else "/"

            content_length = 0
            while True:
                header_line_bytes = await request_reader.readline()
                if header_line_bytes in (b"\r\n", b"\n", b""):
                    break
                header_line = header_line_bytes.decode("latin-1").strip()
                if header_line.lower().startswith("content-length:"):
                    content_length = int(header_line.split(":", maxsplit=1)[1].strip())

            raw_body = await request_reader.readexactly(content_length)
            decoded_payload: dict[str, Any] = json.loads(raw_body.decode("utf-8"))
            webhook_state.recorded_calls.append(
                RecordedWebhookCall(path=request_path, payload=decoded_payload)
            )
            webhook_state.call_received_event.set()

            if request_path.endswith("/fail-503"):
                response_body = b'{"error":"merchant unavailable"}'
                status_line = b"HTTP/1.1 503 Service Unavailable\r\n"
            else:
                response_body = b'{"received":true}'
                status_line = b"HTTP/1.1 200 OK\r\n"

            response_headers = (
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(response_body)}\r\n".encode("ascii")
                + b"Connection: close\r\n\r\n"
            )
            response_writer.write(status_line + response_headers + response_body)
            await response_writer.drain()
        finally:
            response_writer.close()
            await response_writer.wait_closed()

    tcp_server = await asyncio.start_server(
        handle_client_connection,
        host="127.0.0.1",
        port=0,
    )
    bound_port = tcp_server.sockets[0].getsockname()[1]
    webhook_state.base_url = f"http://127.0.0.1:{bound_port}"

    try:
        yield webhook_state
    finally:
        tcp_server.close()
        await tcp_server.wait_closed()


@asynccontextmanager
async def running_background_workers(
    *,
    test_rabbitmq_settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    relay_broker: RabbitBroker,
    gateway_success_rate: float = 1.0,
) -> AsyncIterator[None]:
    outbox_relay = OutboxRelay(
        session_factory=session_factory,
        broker=relay_broker,
        batch_size=20,
        poll_interval_seconds=0.05,
    )
    consumer_broker = create_rabbit_broker(test_rabbitmq_settings.rabbitmq_url)

    async with httpx.AsyncClient(timeout=2.0, trust_env=False) as webhook_http_client:
        payment_gateway = PaymentGatewayEmulator(
            min_delay_seconds=0.01,
            max_delay_seconds=0.02,
            success_rate=gateway_success_rate,
        )
        webhook_sender = WebhookSender(http_client=webhook_http_client)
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
        outbox_relay_task = asyncio.create_task(outbox_relay.run())
        try:
            yield
        finally:
            outbox_relay.request_stop()
            await asyncio.wait_for(outbox_relay_task, timeout=3.0)
            await consumer_broker.stop()


@asynccontextmanager
async def running_api_client(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[httpx.AsyncClient]:
    settings = Settings(_env_file=None, api_key=TEST_API_KEY)
    application = create_application(settings=settings)
    application.state.session_factory = session_factory

    transport = httpx.ASGITransport(app=application)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
    ) as client:
        yield client


async def test_end_to_end_payment_lifecycle_with_idempotency_and_http_webhook(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
    test_rabbitmq_settings: Settings,
) -> None:
    idempotency_key = f"e2e-idem-{uuid4()}"
    request_headers = {
        "X-API-Key": TEST_API_KEY,
        "Idempotency-Key": idempotency_key,
    }

    async with (
        running_local_webhook_server() as webhook_server,
        running_api_client(session_factory) as api_client,
        running_background_workers(
            test_rabbitmq_settings=test_rabbitmq_settings,
            session_factory=session_factory,
            relay_broker=rabbit_broker,
            gateway_success_rate=1.0,
        ),
    ):
        payment_payload = {
            "amount": "4990.00",
            "currency": "RUB",
            "description": "Annual Pro Plan",
            "metadata": {"customer_id": "cust-901"},
            "webhook_url": f"{webhook_server.base_url}/webhooks/ok",
        }

        first_create_response = await api_client.post(
            "/api/v1/payments",
            headers=request_headers,
            json=payment_payload,
        )
        duplicate_create_response = await api_client.post(
            "/api/v1/payments",
            headers=request_headers,
            json=payment_payload,
        )
        conflicting_create_response = await api_client.post(
            "/api/v1/payments",
            headers=request_headers,
            json={**payment_payload, "amount": "5990.00"},
        )

        assert first_create_response.status_code == 202
        assert duplicate_create_response.status_code == 202
        assert duplicate_create_response.json() == first_create_response.json()
        assert conflicting_create_response.status_code == 409

        payment_id = first_create_response.json()["payment_id"]

        await webhook_server.wait_for_call_count(expected_count=1, timeout_seconds=5.0)
        await asyncio.sleep(0.1)

        assert len(webhook_server.recorded_calls) == 1
        delivered_call = webhook_server.recorded_calls[0]
        assert delivered_call.path == "/webhooks/ok"
        assert delivered_call.payload["payment_id"] == payment_id
        assert delivered_call.payload["status"] == PaymentStatus.SUCCEEDED.value
        assert delivered_call.payload["amount"] == "4990.00"
        assert delivered_call.payload["processed_at"] is not None

        details_response = await api_client.get(
            f"/api/v1/payments/{payment_id}",
            headers={"X-API-Key": TEST_API_KEY},
        )
        assert details_response.status_code == 200
        details_body = details_response.json()
        assert details_body["status"] == PaymentStatus.SUCCEEDED.value
        assert details_body["processed_at"] is not None


async def test_end_to_end_backlog_drains_after_workers_start_offline(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
    test_rabbitmq_settings: Settings,
) -> None:
    created_payment_ids: list[str] = []

    async with (
        running_local_webhook_server() as webhook_server,
        running_api_client(session_factory) as api_client,
    ):
        for order_number in range(1, 4):
            create_response = await api_client.post(
                "/api/v1/payments",
                headers={
                    "X-API-Key": TEST_API_KEY,
                    "Idempotency-Key": f"e2e-offline-{order_number}-{uuid4()}",
                },
                json={
                    "amount": f"{100 * order_number}.00",
                    "currency": "USD",
                    "description": f"Queued order #{order_number}",
                    "metadata": {"order_number": order_number},
                    "webhook_url": f"{webhook_server.base_url}/webhooks/ok",
                },
            )
            assert create_response.status_code == 202
            assert create_response.json()["status"] == PaymentStatus.PENDING.value
            created_payment_ids.append(create_response.json()["payment_id"])

        async with session_factory() as verification_session:
            unpublished_events = list(
                (await verification_session.scalars(select(OutboxEvent))).all()
            )
            assert len(unpublished_events) == 3
            assert all(event.published_at is None for event in unpublished_events)

        async with running_background_workers(
            test_rabbitmq_settings=test_rabbitmq_settings,
            session_factory=session_factory,
            relay_broker=rabbit_broker,
            gateway_success_rate=1.0,
        ):
            await webhook_server.wait_for_call_count(expected_count=3, timeout_seconds=5.0)
            await asyncio.sleep(0.1)

        delivered_payment_ids = {
            recorded_call.payload["payment_id"] for recorded_call in webhook_server.recorded_calls
        }
        assert delivered_payment_ids == set(created_payment_ids)

        for payment_id in created_payment_ids:
            details_response = await api_client.get(
                f"/api/v1/payments/{payment_id}",
                headers={"X-API-Key": TEST_API_KEY},
            )
            assert details_response.status_code == 200
            assert details_response.json()["status"] == PaymentStatus.SUCCEEDED.value
            assert details_response.json()["processed_at"] is not None


async def test_end_to_end_failing_http_webhook_exhausts_retries_and_lands_in_dlq(
    session_factory: async_sessionmaker[AsyncSession],
    rabbit_broker: RabbitBroker,
    test_rabbitmq_settings: Settings,
) -> None:
    dead_letter_queue = await rabbit_broker.declare_queue(PAYMENTS_DEAD_LETTER_QUEUE)

    async with (
        running_local_webhook_server() as webhook_server,
        running_api_client(session_factory) as api_client,
        running_background_workers(
            test_rabbitmq_settings=test_rabbitmq_settings,
            session_factory=session_factory,
            relay_broker=rabbit_broker,
            gateway_success_rate=1.0,
        ),
    ):
        create_response = await api_client.post(
            "/api/v1/payments",
            headers={
                "X-API-Key": TEST_API_KEY,
                "Idempotency-Key": f"e2e-dlq-{uuid4()}",
            },
            json={
                "amount": "750.00",
                "currency": "EUR",
                "description": "Unreachable merchant webhook",
                "metadata": {"scenario": "dlq"},
                "webhook_url": f"{webhook_server.base_url}/webhooks/fail-503",
            },
        )
        assert create_response.status_code == 202
        payment_id = create_response.json()["payment_id"]

        dead_letter_message = None
        for _ in range(80):
            dead_letter_message = await dead_letter_queue.get(fail=False)
            if dead_letter_message is not None:
                break
            await asyncio.sleep(0.1)

        assert dead_letter_message is not None
        assert json.loads(dead_letter_message.body.decode("utf-8")) == {"payment_id": payment_id}
        assert dead_letter_message.headers.get(RETRY_COUNT_HEADER) == 3
        assert "503" in str(dead_letter_message.headers.get(FAILURE_REASON_HEADER, ""))
        await dead_letter_message.ack()

        assert len(webhook_server.recorded_calls) == 4
        processed_timestamps = {
            call.payload["processed_at"] for call in webhook_server.recorded_calls
        }
        assert len(processed_timestamps) == 1

        details_response = await api_client.get(
            f"/api/v1/payments/{payment_id}",
            headers={"X-API-Key": TEST_API_KEY},
        )
        assert details_response.status_code == 200
        assert details_response.json()["status"] == PaymentStatus.SUCCEEDED.value
