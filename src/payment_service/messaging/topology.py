from collections.abc import Sequence

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from payment_service.core.config import Settings

PAYMENTS_EXCHANGE_NAME = "payments.exchange"
PAYMENTS_RETRY_EXCHANGE_NAME = "payments.retry.exchange"
PAYMENTS_DEAD_LETTER_EXCHANGE_NAME = "payments.dlx"

PAYMENTS_NEW_QUEUE_NAME = "payments.new"
PAYMENTS_NEW_ROUTING_KEY = "payments.new"

PAYMENTS_DEAD_LETTER_QUEUE_NAME = "payments.dlq"
PAYMENTS_DEAD_LETTER_ROUTING_KEY = "payments.dlq"

RETRY_QUEUE_NAME_PREFIX = "payments.retry"

PAYMENTS_EXCHANGE = RabbitExchange(
    name=PAYMENTS_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)
PAYMENTS_RETRY_EXCHANGE = RabbitExchange(
    name=PAYMENTS_RETRY_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)
PAYMENTS_DEAD_LETTER_EXCHANGE = RabbitExchange(
    name=PAYMENTS_DEAD_LETTER_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)

PAYMENTS_NEW_QUEUE = RabbitQueue(
    name=PAYMENTS_NEW_QUEUE_NAME,
    durable=True,
    routing_key=PAYMENTS_NEW_ROUTING_KEY,
)
PAYMENTS_DEAD_LETTER_QUEUE = RabbitQueue(
    name=PAYMENTS_DEAD_LETTER_QUEUE_NAME,
    durable=True,
    routing_key=PAYMENTS_DEAD_LETTER_ROUTING_KEY,
)


def build_retry_routing_key(attempt_number: int) -> str:
    if attempt_number < 1:
        raise ValueError("Retry attempt_number must be greater than or equal to 1.")
    return f"{RETRY_QUEUE_NAME_PREFIX}.{attempt_number}"


def build_retry_queues(retry_delays_seconds: Sequence[int]) -> list[RabbitQueue]:
    retry_queues: list[RabbitQueue] = []
    for attempt_number, delay_seconds in enumerate(retry_delays_seconds, start=1):
        routing_key = build_retry_routing_key(attempt_number)
        retry_queues.append(
            RabbitQueue(
                name=routing_key,
                durable=True,
                routing_key=routing_key,
                arguments={
                    "x-message-ttl": delay_seconds * 1000,
                    "x-dead-letter-exchange": PAYMENTS_EXCHANGE_NAME,
                    "x-dead-letter-routing-key": PAYMENTS_NEW_ROUTING_KEY,
                },
            )
        )
    return retry_queues


async def declare_messaging_topology(broker: RabbitBroker, settings: Settings) -> None:
    payments_exchange = await broker.declare_exchange(PAYMENTS_EXCHANGE)
    retry_exchange = await broker.declare_exchange(PAYMENTS_RETRY_EXCHANGE)
    dead_letter_exchange = await broker.declare_exchange(PAYMENTS_DEAD_LETTER_EXCHANGE)

    payments_new_queue = await broker.declare_queue(PAYMENTS_NEW_QUEUE)
    await payments_new_queue.bind(
        payments_exchange,
        routing_key=PAYMENTS_NEW_ROUTING_KEY,
    )

    for retry_queue_definition in build_retry_queues(settings.retry_delays_seconds):
        declared_retry_queue = await broker.declare_queue(retry_queue_definition)
        await declared_retry_queue.bind(
            retry_exchange,
            routing_key=retry_queue_definition.routing_key,
        )

    dead_letter_queue = await broker.declare_queue(PAYMENTS_DEAD_LETTER_QUEUE)
    await dead_letter_queue.bind(
        dead_letter_exchange,
        routing_key=PAYMENTS_DEAD_LETTER_ROUTING_KEY,
    )
