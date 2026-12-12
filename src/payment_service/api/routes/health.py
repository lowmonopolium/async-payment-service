from typing import Annotated

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.api.dependencies import get_database_session

health_router = APIRouter(tags=["health"])


class HealthCheckResponse(BaseModel):
    status: str


@health_router.get("/health", response_model=HealthCheckResponse)
async def check_health(
    database_session: Annotated[AsyncSession, Depends(get_database_session)],
) -> HealthCheckResponse:
    await database_session.execute(text("SELECT 1"))
    return HealthCheckResponse(status="ok")
