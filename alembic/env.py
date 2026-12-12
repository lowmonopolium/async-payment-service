import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import Connection, pool
from sqlalchemy.ext.asyncio import create_async_engine

from payment_service.core.config import get_settings
from payment_service.db import models as database_models  # noqa: F401
from payment_service.db.base import Base

alembic_config = context.config

if alembic_config.config_file_name is not None and not alembic_config.attributes.get(
    "skip_logging_configuration",
    False,
):
    fileConfig(alembic_config.config_file_name)

target_metadata = Base.metadata


def resolve_database_url() -> str:
    override_url: str | None = alembic_config.attributes.get("database_url")
    if override_url:
        return override_url
    return get_settings().database_url


def run_migrations_offline() -> None:
    context.configure(
        url=resolve_database_url(),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
        compare_server_default=True,
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
        compare_server_default=True,
    )

    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    connectable = create_async_engine(
        resolve_database_url(),
        poolclass=pool.NullPool,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations_online() -> None:
    provided_connection: Connection | None = alembic_config.attributes.get("connection")
    if provided_connection is not None:
        do_run_migrations(provided_connection)
        return

    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
