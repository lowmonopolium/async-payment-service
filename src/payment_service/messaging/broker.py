from faststream.rabbit import RabbitBroker


def create_rabbit_broker(rabbitmq_url: str) -> RabbitBroker:
    return RabbitBroker(rabbitmq_url)
