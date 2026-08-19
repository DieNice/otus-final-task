from __future__ import annotations

import functools
import os
import sys
from abc import abstractmethod
from functools import partial
from logging import Handler
from typing import Any, Literal, TextIO, cast

from pydantic import Field, PostgresDsn, PrivateAttr
from pydantic_settings import BaseSettings

type ConfigNameType = Literal["prod", "dev", "test", "local_test"]


class LoggerSettings(BaseSettings):
    """Базовые настройки для Logger (loguru)"""

    enqueue: bool = Field(default=True)
    backtrace: bool = Field(default=True)
    diagnose: bool = Field(default=True)
    level: str = Field(default="INFO")
    _sink: Any = PrivateAttr(None)

    @property
    @abstractmethod
    def sink(self) -> TextIO | Handler: ...

    @property
    def as_dict(self) -> dict[str, Any]:
        return {
            "enqueue": self.enqueue,
            "backtrace": self.backtrace,
            "diagnose": self.diagnose,
            "level": self.level,
            "sink": self.sink,
        }


class LoggerProdSettings(LoggerSettings):
    @property
    def sink(self) -> TextIO | Handler:
        if self._sink is None:
            self._sink = sys.stderr
        return self._sink


class LoggerDevSettings(LoggerProdSettings):
    level: str = Field(default="DEBUG")

    @property
    def sink(self) -> TextIO | Handler:
        if self._sink is None:
            self._sink = sys.stderr
        return self._sink


class LoggerTestSettings(LoggerSettings):
    level: str = Field(default="TRACE")

    @property
    def sink(self) -> TextIO | Handler:
        if self._sink is None:
            self._sink = sys.stderr
        return self._sink


class Config(BaseSettings):
    service_name: str = Field(alias="SERVICE_NAME", default="oms-service")
    secret_key: str = Field(alias="SECRET_KEY", default="super-secret-key")
    algorithm: str = Field(default="HS256", alias="ALGORITHM")
    config_name: ConfigNameType = cast(
        ConfigNameType, os.environ.get("CONFIG_NAME", "test")
    )
    access_token_expire_minutes: int = Field(
        default=30, alias="ACCESS_TOKEN_EXPIRE_MINUTES"
    )

    database_uri: PostgresDsn = Field(alias="DATABASE_URI")
    grpc_port: int = Field(alias="GRPC_PORT", default=50051)

    kafka_bootstrap_servers: list[str] = Field(
        alias="KAFKA_BOOTSTRAP_SERVERS", default=["localhost:9092"]
    )

    outbox_poll_interval_seconds: int = Field(
        alias="OUTBOX_POLL_INTERVAL_SECONDS", default=2
    )

    order_created_topic: str = "order.created"
    order_cancelled_topic: str = "order.cancelled"
    order_failed_topic: str = "order.failed"

    redis_host: str = Field(alias="REDIS_HOST", default="localhost")
    redis_port: int = Field(alias="REDIS_PORT", default=6379)
    redis_db: int = Field(alias="REDIS_DB", default=0)
    redis_password: str = Field(alias="REDIS_PASSWORD", default="password")
    redis_username: str = Field(alias="REDIS_USERNAME", default="default")
    idempotency_ttl_seconds: int = Field(alias="IDEMPOTENCY_TTL_SECONDS", default=300)

    # Outbox
    OUTBOX_POLL_INTERVAL_SECONDS: int = 5
    OUTBOX_BATCH_SIZE: int = 100
    OUTBOX_MAX_RETRIES: int = 10

    # Rate Limiting
    RATE_LIMIT_DEFAULT: int = 100
    RATE_LIMIT_WINDOW_SECONDS: int = 60

    account_service_host: str = Field(alias="ACCOUNT_SERVICE_HOST", default="localhost")
    account_service_port: int = Field(alias="ACCOUNT_SERVICE_PORT", default=50052)
    grpc_timeout_seconds: int = Field(alias="GRPC_TIMEOUT_SECONDS", default=10)

    def get_alembic_uri(self) -> str:
        async_conn = self.database_uri.encoded_string()
        return async_conn.replace("postgresql+asyncpg", "postgresql+psycopg2")

    @staticmethod
    def _create_config(config_name: ConfigNameType) -> LoggerSettings:
        match config_name:
            case "prod":
                return LoggerDevSettings()  # ty:ignore[missing-argument]
            case "dev":
                return LoggerDevSettings()  # ty:ignore[missing-argument]
            case "test" | "local_test":
                return LoggerTestSettings()
            case _:
                msg = "Not Allowed config name"
                raise ValueError(msg)

    logger_conf: LoggerSettings = Field(
        default_factory=partial(_create_config, config_name)
    )


@functools.lru_cache
def get_app_config() -> Config:
    """Метод-Зависимость, предоставляющий конфигурацию
    приложения.

    Returns:
        Config: Конфигурация приложения.
    """
    return Config()  # ty:ignore[missing-argument]


config = get_app_config()
