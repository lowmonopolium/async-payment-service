import pytest

from payment_service.core.config import Settings


def test_default_settings_build_valid_connection_urls() -> None:
    settings = Settings(_env_file=None)

    assert settings.database_url == "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    assert settings.rabbitmq_url == "amqp://guest:guest@localhost:5672/"
    assert settings.retry_delays_seconds == (2, 4, 8)


def test_settings_load_overrides_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "postgres")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("RABBITMQ_HOST", "rabbitmq")
    monkeypatch.setenv("RABBITMQ_VHOST", "payments_vhost")
    monkeypatch.setenv("API_KEY", "custom-api-key")

    settings = Settings(_env_file=None)

    assert settings.database_url == "postgresql+asyncpg://payments:payments@postgres:5433/payments"
    assert settings.rabbitmq_url == "amqp://guest:guest@rabbitmq:5672/payments_vhost"
    assert settings.api_key == "custom-api-key"
