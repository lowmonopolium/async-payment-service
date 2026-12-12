from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from payment_service.api.routes import health_router, payments_router
from payment_service.core.config import Settings, get_settings
from payment_service.core.exceptions import (
    AuthenticationError,
    IdempotencyConflictError,
    PaymentNotFoundError,
)
from payment_service.core.logging import configure_logging
from payment_service.db.session import create_database_engine, create_session_factory


@asynccontextmanager
async def application_lifespan(application: FastAPI) -> AsyncIterator[None]:
    settings: Settings = application.state.settings
    configure_logging(settings.log_level)

    owns_database_engine = getattr(application.state, "session_factory", None) is None
    if owns_database_engine:
        database_engine = create_database_engine(settings.database_url)
        application.state.database_engine = database_engine
        application.state.session_factory = create_session_factory(database_engine)

    try:
        yield
    finally:
        if owns_database_engine:
            await application.state.database_engine.dispose()


def register_exception_handlers(application: FastAPI) -> None:
    @application.exception_handler(AuthenticationError)
    async def handle_authentication_error(
        request: Request,
        exception: AuthenticationError,
    ) -> JSONResponse:
        del request
        return JSONResponse(
            status_code=status.HTTP_401_UNAUTHORIZED,
            content={"detail": exception.message},
        )

    @application.exception_handler(PaymentNotFoundError)
    async def handle_payment_not_found_error(
        request: Request,
        exception: PaymentNotFoundError,
    ) -> JSONResponse:
        del request
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"detail": exception.message},
        )

    @application.exception_handler(IdempotencyConflictError)
    async def handle_idempotency_conflict_error(
        request: Request,
        exception: IdempotencyConflictError,
    ) -> JSONResponse:
        del request
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={"detail": exception.message},
        )


def create_application(settings: Settings | None = None) -> FastAPI:
    resolved_settings = settings if settings is not None else get_settings()
    application = FastAPI(
        title=resolved_settings.app_name,
        version="0.1.0",
        lifespan=application_lifespan,
    )
    application.state.settings = resolved_settings

    register_exception_handlers(application)
    application.include_router(health_router)
    application.include_router(payments_router)

    return application


app = create_application()
