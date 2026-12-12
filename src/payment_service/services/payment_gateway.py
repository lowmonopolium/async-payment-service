import asyncio
import logging
import random
from decimal import Decimal
from uuid import UUID

from payment_service.db.models.payment import PaymentStatus

logger = logging.getLogger(__name__)


class PaymentGatewayEmulator:
    def __init__(
        self,
        min_delay_seconds: float = 2.0,
        max_delay_seconds: float = 5.0,
        success_rate: float = 0.9,
        random_generator: random.Random | None = None,
    ) -> None:
        if min_delay_seconds < 0:
            raise ValueError("min_delay_seconds must be greater than or equal to 0.")
        if max_delay_seconds < min_delay_seconds:
            raise ValueError(
                "max_delay_seconds must be greater than or equal to min_delay_seconds."
            )
        if not 0.0 <= success_rate <= 1.0:
            raise ValueError("success_rate must be between 0.0 and 1.0.")

        self._min_delay_seconds = min_delay_seconds
        self._max_delay_seconds = max_delay_seconds
        self._success_rate = success_rate
        self._random_generator = (
            random_generator if random_generator is not None else random.Random()
        )

    async def process_payment(
        self,
        payment_id: UUID,
        amount: Decimal,
        currency: str,
    ) -> PaymentStatus:
        simulated_delay_seconds = self._random_generator.uniform(
            self._min_delay_seconds,
            self._max_delay_seconds,
        )
        await asyncio.sleep(simulated_delay_seconds)

        is_successful = self._random_generator.random() < self._success_rate
        outcome_status = PaymentStatus.SUCCEEDED if is_successful else PaymentStatus.FAILED

        logger.info(
            "Gateway processed payment %s (amount=%s %s, delay=%.2fs, status=%s)",
            payment_id,
            amount,
            currency,
            simulated_delay_seconds,
            outcome_status.value,
        )
        return outcome_status
