from __future__ import annotations

import functools
import os
import sys
from abc import abstractmethod
from functools import partial
from logging import Handler
from typing import Any, Literal, TextIO, cast

import graypy
from pydantic import (
    Field,
    PrivateAttr,
)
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
    graylog_url: str = Field(alias="GRAYLOG_URL")
    graylog_port: int = Field(alias="GRAYLOG_PORT")

    @property
    def sink(self) -> TextIO | Handler:
        if self._sink is None:
            self._sink = graypy.GELFUDPHandler(self.graylog_url, self.graylog_port)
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
    service_name: str = Field(default="execution-service")
    secret_key: str = Field(alias="SECRET_KEY", default="super-secret-key")
    algorithm: str = Field(default="HS256", alias="ALGORITHM")
    config_name: ConfigNameType = cast(
        ConfigNameType, os.environ.get("CONFIG_NAME", "test")
    )
    access_token_expire_minutes: int = Field(
        default=30, alias="ACCESS_TOKEN_EXPIRE_MINUTES"
    )

    redis_host: str = Field(alias="REDIS_HOST", default="localhost")
    redis_port: int = Field(alias="REDIS_PORT", default=6379)
    redis_db: int = Field(alias="REDIS_DB", default=0)
    redis_password: str = Field(alias="REDIS_PASSWORD", default="password")
    redis_username: str = Field(alias="REDIS_USERNAME", default="default")

    kafka_consumer_group: str = Field(
        alias="KAFKA_CONSUMER_GROUP", default="execution-group"
    )
    kafka_bootstrap_servers: list[str] = Field(
        alias="KAFKA_BOOTSTRAP_SERVERS", default=["localhost:9092"]
    )
    kafka_trade_executed_topic: str = Field(
        alias="KAFKA_TRADE_EXECUTED_TOPIC", default="trade.executed"
    )
    kafka_trade_failed_topic: str = Field(
        alias="KAFKA_TRADE_FAILED_TOPIC", default="trade.failed"
    )
    kafka_trade_finalized_topic: str = Field(
        alias="KAFKA_TRADE_FINALIZED_TOPIC", default="trade.finalized"
    )

    # gRPC клиенты
    oms_service_host: str = Field("localhost", alias="OMS_SERVICE_HOST")
    oms_service_port: int = Field(50051, alias="OMS_SERVICE_PORT")

    account_service_host: str = Field("localhost", alias="ACCOUNT_SERVICE_HOST")
    account_service_port: int = Field(50052, alias="ACCOUNT_SERVICE_PORT")
    grpc_timeout_seconds: int = Field(100, alias="GRPC_TIMEOUT_SECONDS")

    max_retries: int = 3
    retry_delay_seconds: int = 5
    idempotency_ttl_seconds: int = Field(alias="IDEMPOTENCY_TTL_SECONDS", default=30)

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
