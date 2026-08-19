# app/grpc_clients.py
"""
gRPC клиент для Account Service.
"""

from __future__ import annotations

from typing import Any

import grpc
from loguru import logger

from app.config import config


class AccountServiceClient:
    """gRPC клиент для Account Service."""

    def __init__(self):
        self.host = config.account_service_host
        self.port = config.account_service_port
        self.channel: grpc.aio.Channel = None
        self.stub = None
        self._connected = False

    async def connect(self) -> None:
        """Устанавливает соединение с Account Service."""
        if self._connected:
            return

        try:
            address = f"{self.host}:{self.port}"
            self.channel = grpc.aio.insecure_channel(
                address,
                options=[
                    ("grpc.keepalive_time_ms", 10000),
                    ("grpc.keepalive_timeout_ms", 5000),
                    ("grpc.keepalive_permit_without_calls", True),
                ],
            )
            # Импортируем сгенерированные файлы
            from app.providers.account_grpc import account_pb2_grpc

            self.stub = account_pb2_grpc.AccountServiceStub(self.channel)
            self._connected = True
            logger.info(f"Connected to Account Service at {address}")
        except Exception as e:
            logger.error(f"Failed to connect to Account Service: {e}")
            raise

    async def disconnect(self) -> None:
        """Закрывает соединение."""
        if self.channel:
            await self.channel.close()
            self._connected = False

    async def create_account(
        self,
        user_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        description: str = "Initial deposit",
    ) -> dict[str, Any]:
        """
        Пополняет баланс пользователя (для начального депозита).
        """
        try:
            await self.connect()
            from app.providers.account_grpc import account_pb2

            request = account_pb2.DepositRequest(
                user_id=str(user_id),
                amount=amount,
                currency=currency,
                idempotency_key=idempotency_key,
                description=description,
            )

            response = await self.stub.Deposit(
                request, timeout=config.grpc_timeout_seconds
            )

            logger.info(f"Deposit successful {user_id=},{amount=},{currency=}")

            return {
                "success": response.success,
                "message": response.message,
                "new_balance": response.new_balance,
                "transaction_id": response.transaction_id,
            }

        except grpc.aio.AioRpcError as e:
            logger.error(f"Failed to deposit {user_id=},{e.code().name},{e.details()}")
            return {
                "success": False,
                "message": f"gRPC error: {e.details()}",
                "new_balance": 0,
                "transaction_id": None,
            }


# Глобальный экземпляр
account_client = AccountServiceClient()
