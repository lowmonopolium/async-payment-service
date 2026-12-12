import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
from alembic import command
from alembic.config import Config
from faststream.rabbit import RabbitBroker
from sqlalchemy import Connection, pool, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from payment_service.core.config import Settings
from payment_service.db.session import create_session_factory
from payment_service.messaging.broker import create_rabbit_broker
from payment_service.messaging.topology import (
    PAYMENTS_DEAD_LETTER_QUEUE,
    PAYMENTS_NEW_QUEUE,
    build_retry_queues,
    declare_messaging_topology,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ALEMBIC_INI_PATH = PROJECT_ROOT / "alembic.ini"


def build_alembic_config(database_url: str, connection: Connection | None = None) -> Config:
    alembic_config = Config(str(ALEMBIC_INI_PATH))
    alembic_config.set_main_option("script_location", str(PROJECT_ROOT / "alembic"))
    alembic_config.attributes["database_url"] = database_url
    alembic_config.attributes["skip_logging_configuration"] = True
    if connection is not None:
        alembic_config.attributes["connection"] = connection
    return alembic_config


def _run_clean_alembic_migrations(connection: Connection, database_url: str) -> None:
    alembic_config = build_alembic_config(database_url=database_url, connection=connection)
    command.downgrade(alembic_config, "base")
    command.upgrade(alembic_config, "head")


async def _prepare_test_database() -> str:
    base_settings = Settings(_env_file=None)
    test_database_name = f"{base_settings.postgres_db}_test"

    admin_settings = base_settings.model_copy(update={"postgres_db": "postgres"})
    test_settings = base_settings.model_copy(update={"postgres_db": test_database_name})

    admin_engine = create_async_engine(
        admin_settings.database_url,
        isolation_level="AUTOCOMMIT",
        poolclass=pool.NullPool,
    )
    try:
        async with admin_engine.connect() as admin_connection:
            existing_database = await admin_connection.scalar(
                text("SELECT 1 FROM pg_database WHERE datname = :database_name"),
                {"database_name": test_database_name},
            )
            if existing_database is None:
                await admin_connection.execute(text(f'CREATE DATABASE "{test_database_name}"'))
    finally:
        await admin_engine.dispose()

    migration_engine = create_async_engine(
        test_settings.database_url,
        poolclass=pool.NullPool,
    )
    try:
        async with migration_engine.begin() as migration_connection:
            await migration_connection.run_sync(
                _run_clean_alembic_migrations,
                test_settings.database_url,
            )
    finally:
        await migration_engine.dispose()

    return test_settings.database_url


@pytest.fixture(scope="session")
def test_database_url() -> str:
    return asyncio.run(_prepare_test_database())


@pytest.fixture
async def database_engine(test_database_url: str) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(
        test_database_url,
        pool_pre_ping=True,
    )
    async with engine.begin() as connection:
        await connection.execute(text("TRUNCATE TABLE payments RESTART IDENTITY CASCADE"))
    try:
        yield engine
    finally:
        async with engine.begin() as connection:
            await connection.execute(text("TRUNCATE TABLE payments RESTART IDENTITY CASCADE"))
        await engine.dispose()


@pytest.fixture
def session_factory(database_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return create_session_factory(database_engine)


@pytest.fixture
async def database_session(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    async with session_factory() as session:
        yield session


def _ensure_test_rabbitmq_vhost() -> Settings:
    base_settings = Settings(_env_file=None)
    test_vhost_name = "payments_test"
    encoded_vhost = quote(test_vhost_name, safe="")
    management_base_url = f"http://{base_settings.rabbitmq_host}:15672/api"
    auth = (base_settings.rabbitmq_user, base_settings.rabbitmq_password)

    with httpx.Client(base_url=management_base_url, auth=auth, timeout=5.0) as client:
        vhost_response = client.put(f"/vhosts/{encoded_vhost}")
        vhost_response.raise_for_status()

        encoded_user = quote(base_settings.rabbitmq_user, safe="")
        permissions_response = client.put(
            f"/permissions/{encoded_vhost}/{encoded_user}",
            json={"configure": ".*", "write": ".*", "read": ".*"},
        )
        permissions_response.raise_for_status()

        for attempt_number in (1, 2, 3):
            queue_name = quote(f"payments.retry.{attempt_number}", safe="")
            delete_response = client.delete(f"/queues/{encoded_vhost}/{queue_name}")
            if delete_response.status_code not in (204, 404):
                delete_response.raise_for_status()

    return base_settings.model_copy(
        update={
            "rabbitmq_vhost": test_vhost_name,
            "retry_delay_seconds_first": 1,
            "retry_delay_seconds_second": 1,
            "retry_delay_seconds_third": 1,
        }
    )


@pytest.fixture(scope="session")
def test_rabbitmq_settings() -> Settings:
    return _ensure_test_rabbitmq_vhost()


async def _purge_all_topology_queues(broker: RabbitBroker, settings: Settings) -> None:
    all_queues = [
        PAYMENTS_NEW_QUEUE,
        PAYMENTS_DEAD_LETTER_QUEUE,
        *build_retry_queues(settings.retry_delays_seconds),
    ]
    for queue_definition in all_queues:
        declared_queue = await broker.declare_queue(queue_definition)
        await declared_queue.purge()


@pytest.fixture
async def rabbit_broker(test_rabbitmq_settings: Settings) -> AsyncIterator[RabbitBroker]:
    broker = create_rabbit_broker(test_rabbitmq_settings.rabbitmq_url)
    async with broker:
        await declare_messaging_topology(broker=broker, settings=test_rabbitmq_settings)
        await _purge_all_topology_queues(broker=broker, settings=test_rabbitmq_settings)
        try:
            yield broker
        finally:
            await _purge_all_topology_queues(broker=broker, settings=test_rabbitmq_settings)
