from functools import lru_cache
from urllib.parse import quote

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "async-payment-service"
    log_level: str = "INFO"

    api_key: str = "dev-secret-api-key"
    api_host: str = "0.0.0.0"
    api_port: int = 8000

    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = "payments"
    postgres_password: str = "payments"
    postgres_db: str = "payments"

    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = 5672
    rabbitmq_user: str = "guest"
    rabbitmq_password: str = "guest"
    rabbitmq_vhost: str = "/"

    outbox_poll_interval_seconds: float = Field(default=0.5, gt=0)
    outbox_batch_size: int = Field(default=50, ge=1, le=500)

    gateway_min_delay_seconds: float = Field(default=2.0, ge=0)
    gateway_max_delay_seconds: float = Field(default=5.0, ge=0)
    gateway_success_rate: float = Field(default=0.9, ge=0.0, le=1.0)

    webhook_timeout_seconds: float = Field(default=5.0, gt=0)
    retry_max_attempts: int = Field(default=3, ge=1)
    retry_delay_seconds_first: int = Field(default=2, ge=1)
    retry_delay_seconds_second: int = Field(default=4, ge=1)
    retry_delay_seconds_third: int = Field(default=8, ge=1)

    @property
    def database_url(self) -> str:
        encoded_user = quote(self.postgres_user, safe="")
        encoded_password = quote(self.postgres_password, safe="")
        return (
            f"postgresql+asyncpg://{encoded_user}:{encoded_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def rabbitmq_url(self) -> str:
        encoded_user = quote(self.rabbitmq_user, safe="")
        encoded_password = quote(self.rabbitmq_password, safe="")
        encoded_vhost = quote(self.rabbitmq_vhost.lstrip("/"), safe="")
        return (
            f"amqp://{encoded_user}:{encoded_password}"
            f"@{self.rabbitmq_host}:{self.rabbitmq_port}/{encoded_vhost}"
        )

    @property
    def retry_delays_seconds(self) -> tuple[int, int, int]:
        return (
            self.retry_delay_seconds_first,
            self.retry_delay_seconds_second,
            self.retry_delay_seconds_third,
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
