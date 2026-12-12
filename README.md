# Async Payment Processing Service

Asynchronous payment processing microservice built with **FastAPI**, **PostgreSQL** (SQLAlchemy 2.0 async + Alembic), **RabbitMQ** (**FastStream**), **Transactional Outbox**, idempotent processing, exponential-backoff **TTL/DLX retry queues**, and a **Dead Letter Queue (DLQ)**.

---

## Architecture

```text
Client
  │  POST /api/v1/payments (X-API-Key, Idempotency-Key)
  ▼
FastAPI API ──(single DB transaction)──► PostgreSQL (payments + outbox)
                                               │
                                   SELECT ... FOR UPDATE SKIP LOCKED
                                   WHERE published_at IS NULL
                                               │
                                               ▼
                                        Outbox Relay
                                               │  publish (PERSISTENT, routing_key="payments.new")
                                               ▼
                                  Exchange: payments.exchange [direct]
                                               │
                                               ▼
                                     Queue: payments.new
                                               │
                                               ▼
                                    FastStream Consumer
                                      1. If status == pending:
                                         emulate gateway (2–5s, 90% succeeded / 10% failed)
                                         → conditional UPDATE WHERE status = 'pending'
                                      2. POST webhook_url (httpx, 5s timeout)
                                         ├── HTTP 2xx ──────────────────────────► ACK
                                         ├── error & retry < 3 ──► payments.retry.exchange
                                         │     ├─ payments.retry.1 (TTL 2s) ──┐
                                         │     ├─ payments.retry.2 (TTL 4s) ──┼─► DLX → payments.new
                                         │     └─ payments.retry.3 (TTL 8s) ──┘
                                         └── error & retry >= 3 ─► payments.dlx ─► payments.dlq (+ x-failure-reason)
```

### Project Layout

```text
├── alembic/                         # Alembic environment and SQL migrations
├── src/payment_service/
│   ├── api/                         # FastAPI routes, dependencies (X-API-Key), Pydantic schemas
│   ├── core/                        # Settings (pydantic-settings), exceptions, logging
│   ├── db/                          # Async engine/session factory and SQLAlchemy models
│   ├── messaging/                   # RabbitMQ topology, broker, outbox relay, FastStream consumer
│   ├── repositories/                # PaymentRepository and OutboxRepository
│   ├── services/                    # PaymentService, PaymentGatewayEmulator, WebhookSender
│   └── main.py                      # FastAPI application factory and lifespan
├── tests/
│   ├── unit/                        # Pure unit tests (no external services required)
│   └── integration/                 # PostgreSQL, RabbitMQ, API, Consumer, and E2E tests
├── Dockerfile                       # Multi-stage build using uv + non-root runtime user
└── docker-compose.yml               # Full stack: postgres, rabbitmq, migrations, api, outbox-relay, consumer
```

---

## Quick Start (Docker Compose)

Start the entire 6-service stack (PostgreSQL, RabbitMQ, automatic Alembic migrations, FastAPI API, Outbox Relay, and FastStream Consumer):

```bash
docker compose up --build -d
```

*(If your environment uses the standalone binary, run `docker-compose up --build -d`.)*

Verify all services are running:

```bash
docker compose ps
curl http://localhost:8000/health
```

Useful endpoints:
- **API Health:** `http://localhost:8000/health`
- **Swagger UI:** `http://localhost:8000/docs`
- **RabbitMQ Management UI:** `http://localhost:15672` (`guest` / `guest`)

---

## Local Development (`uv`)

Requires **Python 3.12+** and [`uv`](https://docs.astral.sh/uv/).

```bash
cp .env.example .env
uv sync --frozen

# Start infrastructure only
docker compose up -d postgres rabbitmq

# Apply database migrations
uv run alembic upgrade head
```

Run each process in its own terminal:

```bash
# Terminal 1: FastAPI API
uv run uvicorn payment_service.main:app --host 0.0.0.0 --port 8000

# Terminal 2: Transactional Outbox Relay
uv run python -m payment_service.messaging.outbox_relay

# Terminal 3: FastStream Consumer
uv run python -m payment_service.messaging.consumer
```

### Quality Checks & Tests

Integration tests automatically create an isolated PostgreSQL database (`payments_test`) and an isolated RabbitMQ virtual host (`payments_test`), so they never interfere with the main stack.

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -v
```

---

## API Usage Examples

All `/api/v1/*` endpoints require the `X-API-Key` header (default: `dev-secret-api-key`).

### 1. Create a Payment (`202 Accepted`)

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-api-key" \
  -H "Idempotency-Key: order-2026-0001" \
  -d '{
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Order #2026-0001",
    "metadata": {"order_id": "2026-0001", "customer": "alice"},
    "webhook_url": "https://httpbin.org/post"
  }'
```

Response (`202 Accepted`):

```json
{
  "payment_id": "8fc89e18-85fa-41f6-b50d-449d0da31ad9",
  "status": "pending",
  "created_at": "2026-12-12T18:20:48.805915Z"
}
```

### 2. Check Payment Status (`200 OK`)

Wait 2–5 seconds for asynchronous gateway processing, then query the payment:

```bash
curl -s http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: dev-secret-api-key"
```

### 3. Verify Idempotency & Payload Conflict Protection

- Repeating the **exact same** `Idempotency-Key` and payload returns the **same** `payment_id` (`202 Accepted`) without creating a duplicate payment or outbox event.
- Reusing the same `Idempotency-Key` with a **different** payload (e.g., `"amount": "9999.00"`) returns **`409 Conflict`**.
- Omitting or passing an invalid `X-API-Key` returns **`401 Unauthorized`**.

### 4. Verify Exponential Retries & Dead Letter Queue (`payments.dlq`)

Create a payment pointing to a failing webhook endpoint (e.g. HTTP `500`):

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-api-key" \
  -H "Idempotency-Key: dlq-demo-0001" \
  -d '{
    "amount": "3200.00",
    "currency": "EUR",
    "description": "Failing webhook demo",
    "metadata": {"demo": "dlq"},
    "webhook_url": "https://httpbin.org/status/500"
  }'
```

After ~20 seconds (gateway emulation + `2s` → `4s` → `8s` retries), inspect `payments.dlq` in RabbitMQ Management UI (`http://localhost:15672/#/queues/%2F/payments.dlq`) or via API:

```bash
curl -s -u guest:guest -X POST http://localhost:15672/api/queues/%2F/payments.dlq/get \
  -H "Content-Type: application/json" \
  -d '{"count": 5, "ackmode": "ack_requeue_true", "encoding": "auto"}'
```

The message lands in `payments.dlq` with `x-retry-count: 3` and `x-failure-reason`, while `payments.processed_at` remains unchanged across all retries (gateway emulation runs only once).

---

## Key Architectural Decisions

- **Transactional Outbox + `FOR UPDATE SKIP LOCKED`:** Payment creation and outbox event insertion execute in a single ACID transaction, eliminating dual-write inconsistencies between PostgreSQL and RabbitMQ. The API remains available even if RabbitMQ is temporarily down. Multiple `outbox-relay` replicas can scale horizontally without duplicating work.
- **Partial Index on Outbox:** `ix_outbox_unpublished` indexes `(created_at) WHERE published_at IS NULL`, keeping the active index small in RAM as historical published rows accumulate.
- **Database-Enforced Idempotency:** `UNIQUE (idempotency_key)` prevents concurrent duplicate inserts under race conditions (`IntegrityError` → rollback → re-read), while `request_hash` (canonical SHA-256 of payload) guards against accidental key reuse with different amounts/parameters (`409 Conflict`).
- **No Long-Lived DB Transactions During External I/O:** The consumer reads the payment in a short session, releases the connection during the 2–5s gateway call, and finalizes state via an atomic conditional update (`UPDATE ... WHERE id = :id AND status = 'pending' RETURNING *`). On webhook retries, already finalized payments bypass gateway emulation.
- **Dedicated Per-Level Retry Queues (`payments.retry.1..3`):** Using separate queues for `2s`, `4s`, and `8s` TTLs avoids RabbitMQ's head-of-line blocking that occurs when mixing variable per-message TTLs in a single queue.
- **Financial & Time Precision:** Monetary values use `NUMERIC(18, 2)` and Python `Decimal` (never `float`); all timestamps use timezone-aware UTC `TIMESTAMPTZ`.

---

## Configuration

All settings are loaded from environment variables (see [`.env.example`](.env.example)):

| Variable | Default | Description |
|---|---|---|
| `API_KEY` | `dev-secret-api-key` | Shared secret validated via `hmac.compare_digest` (`X-API-Key`) |
| `POSTGRES_HOST` / `POSTGRES_PORT` | `localhost` / `5432` | PostgreSQL connection endpoint |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | `payments` / `payments` / `payments` | PostgreSQL credentials and database |
| `RABBITMQ_HOST` / `RABBITMQ_PORT` / `RABBITMQ_VHOST` | `localhost` / `5672` / `/` | RabbitMQ AMQP connection endpoint |
| `OUTBOX_POLL_INTERVAL_SECONDS` / `OUTBOX_BATCH_SIZE` | `0.5` / `50` | Outbox relay polling interval and batch size |
| `GATEWAY_MIN_DELAY_SECONDS` / `GATEWAY_MAX_DELAY_SECONDS` | `2.0` / `5.0` | Simulated payment gateway latency range |
| `GATEWAY_SUCCESS_RATE` | `0.9` | Probability of `succeeded` outcome (`0.0`–`1.0`) |
| `WEBHOOK_TIMEOUT_SECONDS` | `5.0` | HTTP timeout for merchant webhook delivery |
| `RETRY_MAX_ATTEMPTS` | `3` | Maximum webhook retry attempts before routing to `payments.dlq` |
| `RETRY_DELAY_SECONDS_FIRST` / `_SECOND` / `_THIRD` | `2` / `4` / `8` | TTL delays (seconds) for `payments.retry.1..3` |
