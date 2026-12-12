import asyncio
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.core.config import Settings
from payment_service.db.models.outbox import OutboxEvent, OutboxEventType
from payment_service.db.models.payment import Payment, PaymentStatus
from payment_service.main import create_application

TEST_API_KEY = "test-secret-api-key"


@pytest.fixture
async def api_client(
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


def build_payment_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "amount": "1250.50",
        "currency": "RUB",
        "description": "Order #777",
        "metadata": {"order_id": "777", "channel": "web"},
        "webhook_url": "https://merchant.example.com/webhooks/payments",
    }
    payload.update(overrides)
    return payload


async def test_health_endpoint_succeeds_without_api_key(
    api_client: httpx.AsyncClient,
) -> None:
    response = await api_client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.parametrize(
    "headers",
    [
        {"Idempotency-Key": "idem-missing-auth"},
        {"X-API-Key": "wrong-api-key", "Idempotency-Key": "idem-wrong-auth"},
    ],
)
async def test_payments_endpoints_reject_missing_or_invalid_api_key(
    api_client: httpx.AsyncClient,
    headers: dict[str, str],
) -> None:
    create_response = await api_client.post(
        "/api/v1/payments",
        headers=headers,
        json=build_payment_payload(),
    )
    assert create_response.status_code == 401

    get_response = await api_client.get(
        f"/api/v1/payments/{uuid4()}",
        headers={key: value for key, value in headers.items() if key == "X-API-Key"},
    )
    assert get_response.status_code == 401


@pytest.mark.parametrize(
    "headers",
    [
        {"X-API-Key": TEST_API_KEY},
        {"X-API-Key": TEST_API_KEY, "Idempotency-Key": "   "},
    ],
)
async def test_create_payment_requires_non_blank_idempotency_key(
    api_client: httpx.AsyncClient,
    headers: dict[str, str],
) -> None:
    response = await api_client.post(
        "/api/v1/payments",
        headers=headers,
        json=build_payment_payload(),
    )
    assert response.status_code == 422


async def test_create_payment_persists_payment_and_outbox_and_get_returns_full_details(
    api_client: httpx.AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    idempotency_key = f"idem-{uuid4()}"

    create_response = await api_client.post(
        "/api/v1/payments",
        headers={
            "X-API-Key": TEST_API_KEY,
            "Idempotency-Key": idempotency_key,
        },
        json=build_payment_payload(),
    )

    assert create_response.status_code == 202
    created_body = create_response.json()
    payment_id = UUID(created_body["payment_id"])
    assert created_body["status"] == PaymentStatus.PENDING.value
    assert created_body["created_at"] is not None

    details_response = await api_client.get(
        f"/api/v1/payments/{payment_id}",
        headers={"X-API-Key": TEST_API_KEY},
    )

    assert details_response.status_code == 200
    details_body = details_response.json()
    assert details_body == {
        "payment_id": str(payment_id),
        "amount": "1250.50",
        "currency": "RUB",
        "description": "Order #777",
        "metadata": {"order_id": "777", "channel": "web"},
        "status": "pending",
        "idempotency_key": idempotency_key,
        "webhook_url": "https://merchant.example.com/webhooks/payments",
        "created_at": created_body["created_at"],
        "processed_at": None,
    }

    async with session_factory() as verification_session:
        outbox_events = list(
            (
                await verification_session.scalars(
                    select(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id)
                )
            ).all()
        )
        assert len(outbox_events) == 1
        assert outbox_events[0].event_type == OutboxEventType.PAYMENT_CREATED.value
        assert outbox_events[0].payload == {"payment_id": str(payment_id)}
        assert outbox_events[0].published_at is None


async def test_create_payment_is_idempotent_for_repeated_identical_requests(
    api_client: httpx.AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    idempotency_key = f"idem-{uuid4()}"
    headers = {
        "X-API-Key": TEST_API_KEY,
        "Idempotency-Key": idempotency_key,
    }

    first_response = await api_client.post(
        "/api/v1/payments",
        headers=headers,
        json=build_payment_payload(
            amount="1250.5",
            metadata={"channel": "web", "order_id": "777"},
        ),
    )
    second_response = await api_client.post(
        "/api/v1/payments",
        headers=headers,
        json=build_payment_payload(
            amount="1250.50",
            metadata={"order_id": "777", "channel": "web"},
        ),
    )

    assert first_response.status_code == 202
    assert second_response.status_code == 202
    assert second_response.json() == first_response.json()

    async with session_factory() as verification_session:
        payments_count = await verification_session.scalar(select(func.count(Payment.id)))
        outbox_count = await verification_session.scalar(select(func.count(OutboxEvent.id)))
        assert payments_count == 1
        assert outbox_count == 1


async def test_create_payment_returns_409_conflict_when_idempotency_key_reused_with_new_payload(
    api_client: httpx.AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    idempotency_key = f"idem-{uuid4()}"
    headers = {
        "X-API-Key": TEST_API_KEY,
        "Idempotency-Key": idempotency_key,
    }

    first_response = await api_client.post(
        "/api/v1/payments",
        headers=headers,
        json=build_payment_payload(amount="100.00"),
    )
    assert first_response.status_code == 202

    conflicting_response = await api_client.post(
        "/api/v1/payments",
        headers=headers,
        json=build_payment_payload(amount="200.00"),
    )
    assert conflicting_response.status_code == 409

    async with session_factory() as verification_session:
        payments_count = await verification_session.scalar(select(func.count(Payment.id)))
        outbox_count = await verification_session.scalar(select(func.count(OutboxEvent.id)))
        assert payments_count == 1
        assert outbox_count == 1


async def test_concurrent_duplicate_requests_produce_single_payment_and_outbox_event(
    api_client: httpx.AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    idempotency_key = f"idem-concurrent-{uuid4()}"
    headers = {
        "X-API-Key": TEST_API_KEY,
        "Idempotency-Key": idempotency_key,
    }
    payload = build_payment_payload()

    responses = await asyncio.gather(
        *(api_client.post("/api/v1/payments", headers=headers, json=payload) for _ in range(5))
    )

    assert all(response.status_code == 202 for response in responses)
    returned_payment_ids = {response.json()["payment_id"] for response in responses}
    assert len(returned_payment_ids) == 1

    async with session_factory() as verification_session:
        payments_count = await verification_session.scalar(select(func.count(Payment.id)))
        outbox_count = await verification_session.scalar(select(func.count(OutboxEvent.id)))
        assert payments_count == 1
        assert outbox_count == 1


async def test_get_payment_returns_404_when_payment_does_not_exist(
    api_client: httpx.AsyncClient,
) -> None:
    response = await api_client.get(
        f"/api/v1/payments/{uuid4()}",
        headers={"X-API-Key": TEST_API_KEY},
    )

    assert response.status_code == 404
