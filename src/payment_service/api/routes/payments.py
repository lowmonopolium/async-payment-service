from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, status

from payment_service.api.dependencies import (
    get_idempotency_key,
    get_payment_service,
    verify_api_key,
)
from payment_service.api.schemas.payment import (
    CreatePaymentRequest,
    CreatePaymentResponse,
    PaymentDetailsResponse,
)
from payment_service.services.payment_service import PaymentService

payments_router = APIRouter(
    prefix="/api/v1/payments",
    tags=["payments"],
    dependencies=[Depends(verify_api_key)],
)


@payments_router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=CreatePaymentResponse,
)
async def create_payment(
    payment_request: CreatePaymentRequest,
    idempotency_key: Annotated[str, Depends(get_idempotency_key)],
    payment_service: Annotated[PaymentService, Depends(get_payment_service)],
) -> CreatePaymentResponse:
    payment = await payment_service.create_payment(
        idempotency_key=idempotency_key,
        payment_request=payment_request,
    )
    return CreatePaymentResponse.from_payment(payment)


@payments_router.get(
    "/{payment_id}",
    status_code=status.HTTP_200_OK,
    response_model=PaymentDetailsResponse,
)
async def get_payment(
    payment_id: UUID,
    payment_service: Annotated[PaymentService, Depends(get_payment_service)],
) -> PaymentDetailsResponse:
    payment = await payment_service.get_payment(payment_id)
    return PaymentDetailsResponse.from_payment(payment)
