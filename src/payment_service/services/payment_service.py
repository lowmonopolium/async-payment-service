import hashlib
import json
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service.api.schemas.payment import CreatePaymentRequest
from payment_service.core.exceptions import IdempotencyConflictError, PaymentNotFoundError
from payment_service.db.models.outbox import OutboxEvent, OutboxEventType
from payment_service.db.models.payment import Payment, PaymentStatus
from payment_service.repositories.outbox_repository import OutboxRepository
from payment_service.repositories.payment_repository import PaymentRepository


def compute_payment_request_hash(payment_request: CreatePaymentRequest) -> str:
    normalized_payload = {
        "amount": str(payment_request.amount.quantize(Decimal("0.01"))),
        "currency": payment_request.currency.value,
        "description": payment_request.description,
        "metadata": payment_request.metadata,
        "webhook_url": str(payment_request.webhook_url),
    }
    serialized_payload = json.dumps(
        normalized_payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(serialized_payload.encode("utf-8")).hexdigest()


class PaymentService:
    def __init__(self, database_session: AsyncSession) -> None:
        self._database_session = database_session
        self._payment_repository = PaymentRepository(database_session)
        self._outbox_repository = OutboxRepository(database_session)

    async def create_payment(
        self,
        idempotency_key: str,
        payment_request: CreatePaymentRequest,
    ) -> Payment:
        request_hash = compute_payment_request_hash(payment_request)

        existing_payment = await self._payment_repository.get_by_idempotency_key(idempotency_key)
        if existing_payment is not None:
            self._verify_request_hash_matches(
                existing_payment=existing_payment,
                expected_request_hash=request_hash,
            )
            return existing_payment

        payment_id = uuid4()
        quantized_amount = payment_request.amount.quantize(Decimal("0.01"))

        new_payment = Payment(
            id=payment_id,
            amount=quantized_amount,
            currency=payment_request.currency.value,
            description=payment_request.description,
            payment_metadata=payment_request.metadata,
            status=PaymentStatus.PENDING.value,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            webhook_url=str(payment_request.webhook_url),
        )
        outbox_event = OutboxEvent(
            aggregate_id=payment_id,
            event_type=OutboxEventType.PAYMENT_CREATED.value,
            payload={"payment_id": str(payment_id)},
        )

        try:
            await self._payment_repository.create(new_payment)
            await self._outbox_repository.create(outbox_event)
            await self._database_session.commit()
        except IntegrityError:
            await self._database_session.rollback()
            concurrent_payment = await self._payment_repository.get_by_idempotency_key(
                idempotency_key
            )
            if concurrent_payment is None:
                raise
            self._verify_request_hash_matches(
                existing_payment=concurrent_payment,
                expected_request_hash=request_hash,
            )
            return concurrent_payment

        return new_payment

    async def get_payment(self, payment_id: UUID) -> Payment:
        payment = await self._payment_repository.get_by_id(payment_id)
        if payment is None:
            raise PaymentNotFoundError(payment_id)
        return payment

    @staticmethod
    def _verify_request_hash_matches(
        *,
        existing_payment: Payment,
        expected_request_hash: str,
    ) -> None:
        if existing_payment.request_hash != expected_request_hash:
            raise IdempotencyConflictError(existing_payment.idempotency_key)
