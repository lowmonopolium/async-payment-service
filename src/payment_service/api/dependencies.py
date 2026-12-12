import hmac
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Header, Request, Security
from fastapi.security import APIKeyHeader
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payment_service.core.config import Settings
from payment_service.core.exceptions import AuthenticationError
from payment_service.services.payment_service import PaymentService

api_key_header_scheme = APIKeyHeader(name="X-API-Key", auto_error=False)


def get_application_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def verify_api_key(
    provided_api_key: Annotated[str | None, Security(api_key_header_scheme)],
    settings: Annotated[Settings, Depends(get_application_settings)],
) -> None:
    if provided_api_key is None or not hmac.compare_digest(provided_api_key, settings.api_key):
        raise AuthenticationError()


def get_idempotency_key(
    idempotency_key: Annotated[
        str,
        Header(
            alias="Idempotency-Key",
            min_length=1,
            max_length=255,
            pattern=r"\S",
        ),
    ],
) -> str:
    return idempotency_key


async def get_database_session(request: Request) -> AsyncIterator[AsyncSession]:
    session_factory: async_sessionmaker[AsyncSession] = request.app.state.session_factory
    async with session_factory() as database_session:
        yield database_session


def get_payment_service(
    database_session: Annotated[AsyncSession, Depends(get_database_session)],
) -> PaymentService:
    return PaymentService(database_session)
