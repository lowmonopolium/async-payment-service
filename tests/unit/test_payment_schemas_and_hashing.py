from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from payment_service.api.schemas.payment import CreatePaymentRequest
from payment_service.db.models.payment import PaymentCurrency
from payment_service.services.payment_service import compute_payment_request_hash


def build_valid_request_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "amount": "1500.50",
        "currency": "RUB",
        "description": "Subscription renewal",
        "metadata": {"user_id": "u-1", "plan": "pro"},
        "webhook_url": "https://merchant.example.com/webhooks/payment",
    }
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    "invalid_overrides",
    [
        {"amount": "0"},
        {"amount": "-10.00"},
        {"amount": "10.123"},
        {"currency": "GBP"},
        {"webhook_url": "not-a-valid-url"},
        {"unexpected_field": "rejected"},
    ],
)
def test_create_payment_request_rejects_invalid_payloads(
    invalid_overrides: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        CreatePaymentRequest.model_validate(build_valid_request_payload(**invalid_overrides))


def test_compute_payment_request_hash_is_canonical_for_decimals_and_json_key_order() -> None:
    first_request = CreatePaymentRequest.model_validate(
        build_valid_request_payload(
            amount=Decimal("100"),
            metadata={"b": 2, "a": 1},
        )
    )
    second_request = CreatePaymentRequest.model_validate(
        build_valid_request_payload(
            amount=Decimal("100.00"),
            metadata={"a": 1, "b": 2},
        )
    )

    assert compute_payment_request_hash(first_request) == compute_payment_request_hash(
        second_request
    )


def test_compute_payment_request_hash_changes_when_any_business_field_differs() -> None:
    baseline_request = CreatePaymentRequest.model_validate(build_valid_request_payload())
    baseline_hash = compute_payment_request_hash(baseline_request)

    modified_amount = CreatePaymentRequest.model_validate(
        build_valid_request_payload(amount="1500.51")
    )
    modified_currency = CreatePaymentRequest.model_validate(
        build_valid_request_payload(currency=PaymentCurrency.USD.value)
    )
    modified_webhook = CreatePaymentRequest.model_validate(
        build_valid_request_payload(webhook_url="https://other.example.com/hook")
    )

    assert compute_payment_request_hash(modified_amount) != baseline_hash
    assert compute_payment_request_hash(modified_currency) != baseline_hash
    assert compute_payment_request_hash(modified_webhook) != baseline_hash
