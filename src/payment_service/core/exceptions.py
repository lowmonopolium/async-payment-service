from uuid import UUID


class PaymentServiceError(Exception):
    """Base exception for domain and application errors."""


class AuthenticationError(PaymentServiceError):
    def __init__(self, message: str = "Invalid or missing API key.") -> None:
        super().__init__(message)
        self.message = message


class PaymentNotFoundError(PaymentServiceError):
    def __init__(self, payment_id: UUID) -> None:
        message = f"Payment '{payment_id}' was not found."
        super().__init__(message)
        self.payment_id = payment_id
        self.message = message


class IdempotencyConflictError(PaymentServiceError):
    def __init__(self, idempotency_key: str) -> None:
        message = (
            f"Idempotency-Key '{idempotency_key}' has already been used "
            "with a different request payload."
        )
        super().__init__(message)
        self.idempotency_key = idempotency_key
        self.message = message


class WebhookDeliveryError(PaymentServiceError):
    def __init__(
        self,
        webhook_url: str,
        reason: str,
        status_code: int | None = None,
    ) -> None:
        message = f"Failed to deliver webhook to '{webhook_url}': {reason}"
        super().__init__(message)
        self.webhook_url = webhook_url
        self.reason = reason
        self.status_code = status_code
        self.message = message
