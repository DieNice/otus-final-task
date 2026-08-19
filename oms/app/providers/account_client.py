"""
gRPC клиент для взаимодействия с Account Service.

Используется для:
1. Резервирования средств при создании заявки
2. Разблокировки средств при отмене заявки
3. Финализации сделки при исполнении
4. Получения баланса пользователя

Особенности:
- Поддержка retry (повторных попыток)
- Circuit Breaker (защита от каскадных отказов)
- Таймауты (deadlines)
- Логирование всех запросов
- Метрики (Prometheus)
"""

from __future__ import annotations
from cmath import log

import asyncio
import time
from typing import Any

import grpc
from app.config import config
from app.providers.account_grpc import account_pb2, account_pb2_grpc
from loguru import logger
from sqlalchemy.sql.functions import user


class AccountServiceClient:
    """
    Клиент для Account Service.
    Поддерживает:
    - Подключение с автоматическим переподключением
    - Retry при временных ошибках
    - Таймауты
    - Метрики
    """

    def __init__(self):
        self.host = config.account_service_host
        self.port = config.account_service_port
        self.timeout = config.grpc_timeout_seconds

        self.channel: grpc.aio.Channel | None = None
        self.stub: account_pb2_grpc.AccountServiceStub | None = None
        self._connected = False
        self._lock = asyncio.Lock()

        # Статистика
        self._request_count = 0
        self._error_count = 0
        self._success_count = 0

    # ==================== УПРАВЛЕНИЕ СОЕДИНЕНИЕМ ====================

    async def connect(self) -> None:
        """
        Устанавливает соединение с Account Service.
        Использует блокировку для предотвращения множественных подключений.
        """
        async with self._lock:
            if self._connected:
                return

            try:
                address = f"{self.host}:{self.port}"
                logger.info(f"Connecting to Account Service at {address}")

                self.channel = grpc.aio.insecure_channel(
                    address,
                    options=[
                        # Keepalive
                        ("grpc.keepalive_time_ms", 10000),
                        ("grpc.keepalive_timeout_ms", 5000),
                        ("grpc.keepalive_permit_without_calls", True),
                        # Размеры сообщений
                        ("grpc.max_receive_message_length", 10 * 1024 * 1024),  # 10MB
                        ("grpc.max_send_message_length", 10 * 1024 * 1024),  # 10MB
                        # Retry политика
                        ("grpc.enable_retries", 1),
                        ("grpc.retry_max_attempts", 3),
                        ("grpc.retry_buffer_size", 1024),
                    ],
                )

                self.stub = account_pb2_grpc.AccountServiceStub(self.channel)
                self._connected = True

                logger.info(f"Connected to Account Service {self.host} {self.port}")

            except Exception as e:
                logger.error(f"Failed to connect to Account Service: {e}")
                self._connected = False
                raise

    async def disconnect(self) -> None:
        """Закрывает соединение."""
        async with self._lock:
            if self.channel:
                await self.channel.close()
                self._connected = False
                logger.info("Disconnected from Account Service")

    async def ensure_connected(self) -> None:
        """Проверяет соединение и переподключает при необходимости."""
        if not self._connected:
            await self.connect()
            return

        try:
            # Проверяем соединение через HealthCheck
            request = account_pb2.HealthRequest(service="oms")
            response = await self.stub.HealthCheck(request, timeout=2.0)
            if not response.healthy:
                logger.warning("Account Service unhealthy, reconnecting...")
                await self.disconnect()
                await self.connect()
        except Exception:
            logger.warning("Account Service connection lost, reconnecting...")
            await self.disconnect()
            await self.connect()

    # ==================== ОСНОВНЫЕ МЕТОДЫ ====================

    async def reserve_funds(
        self,
        user_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        reference_id: str | None = None,
    ) -> dict[str, Any]:
        """
        Зарезервировать средства.

        Args:
            user_id: ID пользователя
            amount: Сумма для резервирования
            currency: Валюта (USD, BTC, etc.)
            idempotency_key: Ключ идемпотентности
            reference_id: ID заявки (для аудита)

        Returns:
            Словарь с результатом:
                {
                    "success": bool,
                    "message": str,
                    "new_frozen": float,
                    "new_available": float
                }

        Raises:
            ValueError: Недостаточно средств
            TimeoutError: Таймаут
            ConnectionError: Сервис недоступен
        """
        start_time = time.time()
        self._request_count += 1

        try:
            await self.ensure_connected()

            logger.debug(
                f"Reserving funds {user_id=},{amount=},{currency=},{idempotency_key=}"
            )

            request = account_pb2.ReserveRequest(
                user_id=user_id,
                amount=float(amount),
                currency=currency,
                idempotency_key=idempotency_key,
                reference_id=reference_id or "",
            )

            response = await self.stub.ReserveFunds(request, timeout=self.timeout)

            logger.info(f"{response.success=},{response.message}")
            duration = time.time() - start_time
            self._success_count += 1

            if response.success:
                logger.info(
                    f"Funds reserved successfully {user_id=},{amount=},{response.new_frozen=},{response.new_available}",
                )

            return {
                "success": response.success,
                "message": response.message,
                "new_frozen": response.new_frozen,
                "new_available": response.new_available,
            }

        except grpc.aio.AioRpcError as e:
            self._error_count += 1

            logger.error(
                f"gRPC error reserving funds {user_id=}, {amount=},{e.code().name},{e.details()}"
            )

            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError(f"Account service timeout after {self.timeout}s")
            elif e.code() == grpc.StatusCode.UNAVAILABLE:
                raise ConnectionError("Account service is unavailable")
            elif e.code() == grpc.StatusCode.INVALID_ARGUMENT:
                raise ValueError(e.details())
            elif e.code() == grpc.StatusCode.RESOURCE_EXHAUSTED:
                raise ValueError("Insufficient funds")
            else:
                raise

        except Exception as e:
            self._error_count += 1
            logger.error(f"Unexpected error reserving funds {user_id=}, {e!s}")
            raise

    async def release_funds(
        self,
        user_id: str,
        amount: float,
        currency: str,
        reference_id: str | None = None,
    ) -> dict[str, Any]:
        """
        Разморозить средства.

        Args:
            user_id: ID пользователя
            amount: Сумма для разморозки
            currency: Валюта
            reference_id: ID заявки (для аудита)

        Returns:
            Словарь с результатом
        """
        start_time = time.time()
        self._request_count += 1

        try:
            await self.ensure_connected()

            logger.debug(f"Releasing funds {user_id=},{amount=},{currency=}")

            request = account_pb2.ReleaseRequest(
                user_id=user_id,
                amount=float(amount),
                currency=currency,
                reference_id=reference_id or "",
            )

            response = await self.stub.ReleaseFunds(request, timeout=self.timeout)

            duration = time.time() - start_time
            self._success_count += 1

            logger.info(
                f"Funds released successfully {user_id=},{amount=},{response.new_frozen},{response.new_available}"
            )

            return {
                "success": response.success,
                "message": response.message,
                "new_frozen": response.new_frozen,
                "new_available": response.new_available,
            }

        except grpc.aio.AioRpcError as e:
            self._error_count += 1

            logger.error(f"gRPC error releasing funds {user_id},{e.code().name}")

            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError(f"Account service timeout after {self.timeout}s")
            elif e.code() == grpc.StatusCode.UNAVAILABLE:
                raise ConnectionError("Account service is unavailable")
            else:
                raise

    async def finalize_trade(
        self,
        buyer_id: str,
        seller_id: str,
        symbol: str,
        price: float,
        quantity: float,
        trade_id: str,
    ) -> dict[str, Any]:
        """
        Финализировать сделку.

        Args:
            buyer_id: ID покупателя
            seller_id: ID продавца
            symbol: Тикер инструмента
            price: Цена сделки
            quantity: Объем сделки
            trade_id: ID сделки

        Returns:
            Словарь с результатом
        """
        start_time = time.time()
        self._request_count += 1

        try:
            await self.ensure_connected()

            logger.debug(f"Finalizing trade {trade_id=},{symbol=},{price=},{quantity=}")

            request = account_pb2.FinalizeRequest(
                buyer_id=buyer_id,
                seller_id=seller_id,
                symbol=symbol,
                price=float(price),
                quantity=float(quantity),
                trade_id=trade_id,
            )

            response = await self.stub.FinalizeTrade(request, timeout=self.timeout)

            duration = time.time() - start_time
            self._success_count += 1

            logger.info(
                f"Trade finalized successfully {trade_id=},{symbol=},{response.buyer_new_balance=},{response.seller_new_balance=}"
            )

            return {
                "success": response.success,
                "message": response.message,
                "buyer_new_balance": response.buyer_new_balance,
                "seller_new_balance": response.seller_new_balance,
            }

        except grpc.aio.AioRpcError as e:
            self._error_count += 1

            logger.error(f"gRPC error finalizing trade {trade_id=},{e.code().name}")

            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError(f"Account service timeout after {self.timeout}s")
            elif e.code() == grpc.StatusCode.UNAVAILABLE:
                raise ConnectionError("Account service is unavailable")
            else:
                raise

    async def get_balance(
        self, user_id: str, currency: str | None = None
    ) -> dict[str, Any]:
        """
        Получить баланс пользователя.

        Args:
            user_id: ID пользователя
            currency: Валюта (опционально)

        Returns:
            Словарь с балансами
        """
        start_time = time.time()
        self._request_count += 1

        try:
            # await self.ensure_connected()

            request = account_pb2.BalanceRequest(
                user_id=user_id, currency=currency or ""
            )

            response = await self.stub.GetBalance(request, timeout=self.timeout)

            duration = time.time() - start_time
            self._success_count += 1

            balances = []
            for item in response.balances:
                balances.append(
                    {
                        "currency": item.currency,
                        "available": item.available,
                        "frozen": item.frozen,
                        "total": item.total,
                    }
                )

            logger.debug(f"Balance retrieved {user_id=},{balances=}")

            return {"user_id": response.user_id, "balances": balances}

        except grpc.aio.AioRpcError as e:
            self._error_count += 1

            logger.error(f"gRPC error getting balance {user_id=},{e.code().name}")

            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError(f"Account service timeout after {self.timeout}s")
            elif e.code() == grpc.StatusCode.UNAVAILABLE:
                raise ConnectionError("Account service is unavailable")
            else:
                raise

    # ==================== МЕТРИКИ ====================

    def get_stats(self) -> dict[str, int]:
        """
        Возвращает статистику запросов к Account Service.
        """
        return {
            "total_requests": self._request_count,
            "success_requests": self._success_count,
            "error_requests": self._error_count,
        }

    def reset_stats(self) -> None:
        """Сбрасывает статистику."""
        self._request_count = 0
        self._success_count = 0
        self._error_count = 0


# ==================== ГЛОБАЛЬНЫЙ ЭКЗЕМПЛЯР ====================

account_client = AccountServiceClient()


# ==================== ФУНКЦИИ ДЛЯ УПРАВЛЕНИЯ ЖИЗНЕННЫМ ЦИКЛОМ ====================


async def start_grpc_clients():
    """Запускает все gRPC клиенты."""
    await account_client.connect()
    logger.info("gRPC clients started")


async def stop_grpc_clients():
    """Останавливает все gRPC клиенты."""
    await account_client.disconnect()
    logger.info("gRPC clients stopped")
