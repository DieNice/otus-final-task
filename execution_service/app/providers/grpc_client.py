from __future__ import annotations

"""
gRPC клиенты для OMS и Account Service.
"""

from typing import Any

import grpc
from loguru import logger

from app.config import config


class OMSClient:
    """gRPC клиент для OMS Service."""

    def __init__(self):
        self.host = config.oms_service_host
        self.port = config.oms_service_port
        self.channel = None
        self.stub = None
        self._connected = False

    async def connect(self):
        if self._connected:
            return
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
        from app.providers.oms_grpc import oms_pb2_grpc

        self.stub = oms_pb2_grpc.OrderServiceStub(self.channel)
        self._connected = True
        logger.info(f"Connected to OMS at {address}")

    async def disconnect(self):
        if self.channel:
            await self.channel.close()
            self._connected = False

    async def update_order_status(
        self, order_id: str, status: str, filled_quantity: float
    ) -> bool:
        """
        Обновляет статус заявки в OMS.
        """
        try:
            await self.connect()
            from app.providers.oms_grpc import oms_pb2

            request = oms_pb2.UpdateOrderStatusRequest(
                order_id=order_id, status=status, filled_quantity=filled_quantity
            )

            await self.stub.UpdateOrderStatus(
                request, timeout=config.grpc_timeout_seconds
            )

            logger.debug(
                "Order status updated",
                order_id=order_id,
                status=status,
                filled_quantity=filled_quantity,
            )
            return True

        except grpc.aio.AioRpcError as e:
            logger.error(
                "Failed to update order status",
                order_id=order_id,
                code=e.code().name,
                details=e.details(),
            )
            raise
        except Exception as e:
            logger.error(f"Failed to update order status: {e}", exc_info=True)
            raise


class AccountClient:
    """gRPC клиент для Account Service."""

    def __init__(self):
        self.host = config.account_service_host
        self.port = config.account_service_port
        self.channel = None
        self.stub = None
        self._connected = False

    async def connect(self):
        if self._connected:
            return
        address = f"{self.host}:{self.port}"
        self.channel = grpc.aio.insecure_channel(
            address,
            options=[
                ("grpc.keepalive_time_ms", 10000),
                ("grpc.keepalive_timeout_ms", 5000),
                ("grpc.keepalive_permit_without_calls", True),
            ],
        )
        from app.providers.account_grpc import account_pb2_grpc

        self.stub = account_pb2_grpc.AccountServiceStub(self.channel)
        self._connected = True
        logger.info(f"Connected to Account Service at {address}")

    async def disconnect(self):
        if self.channel:
            await self.channel.close()
            self._connected = False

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
        Финализирует сделку в Account Service.
        """
        try:
            await self.connect()
            from app.providers.account_grpc import account_pb2

            request = account_pb2.FinalizeRequest(
                buyer_id=buyer_id,
                seller_id=seller_id,
                symbol=symbol,
                price=float(price),
                quantity=float(quantity),
                trade_id=trade_id,
            )

            response = await self.stub.FinalizeTrade(
                request, timeout=config.grpc_timeout_seconds
            )

            logger.info(
                "Trade finalized in Account",
                trade_id=trade_id,
                symbol=symbol,
                buyer_new_balance=response.buyer_new_balance,
                seller_new_balance=response.seller_new_balance,
            )

            return {
                "success": response.success,
                "message": response.message,
                "buyer_new_balance": response.buyer_new_balance,
                "seller_new_balance": response.seller_new_balance,
            }

        except grpc.aio.AioRpcError as e:
            logger.error(
                "Failed to finalize trade in Account",
                trade_id=trade_id,
                code=e.code().name,
                details=e.details(),
            )
            raise
        except Exception as e:
            logger.error(f"Failed to finalize trade: {e}", exc_info=True)
            raise


# Глобальные экземпляры
oms_client = OMSClient()
account_client = AccountClient()
