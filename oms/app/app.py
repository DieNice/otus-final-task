import asyncio
import json
from concurrent import futures
from datetime import datetime

import grpc
from google.protobuf import empty_pb2, timestamp_pb2
from loguru import logger

from app.config import config
from app.db import async_session
from app.interceptors import (
    AuthInterceptor,
    ErrorHandlingInterceptor,
    LoggingInterceptor,
    MetricsInterceptor,
)
from app.oms_grpc import oms_pb2, oms_pb2_grpc
from app.providers.kafka_producer import broker

# from app.redis_client import redis_client
from app.providers.redis_client import _redis_client
from app.services.order import OrderService
from app.services.outbox import outbox_worker


class OrderServiceServicer(oms_pb2_grpc.OrderServiceServicer):
    """Реализация gRPC сервиса."""

    async def CreateOrder(self, request, context):
        """Создание заявки."""
        try:
            async with async_session() as db:
                service = OrderService(db)
                order = await service.create_order(
                    user_id=request.user_id,
                    symbol=request.symbol,
                    side=request.side,
                    order_type=request.order_type,
                    price=request.price,
                    quantity=request.quantity,
                    idempotency_key=request.idempotency_key,
                )

                return self._order_to_response(order)

        except ValueError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        except PermissionError as e:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, str(e))
        except TimeoutError as e:
            await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, str(e))
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def CancelOrder(self, request, context):
        """Отмена заявки."""
        try:
            async with async_session() as db:
                service = OrderService(db)
                order = await service.cancel_order(
                    order_id=request.order_id, user_id=request.user_id
                )

                return oms_pb2.CancelOrderResponse(
                    order_id=str(order.id),
                    status=order.status,
                    message="Order cancelled successfully",
                )

        except ValueError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        except PermissionError as e:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, str(e))
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def GetOrder(self, request, context):
        """Получение заявки по ID."""
        try:
            async with async_session() as db:
                service = OrderService(db)
                order = await service.get_order_by_id(
                    order_id=request.order_id, user_id=request.user_id
                )
                return self._order_to_response(order)

        except ValueError as e:
            await context.abort(grpc.StatusCode.NOT_FOUND, str(e))
        except PermissionError as e:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, str(e))
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def ListOrders(self, request, context):
        """Получение списка заявок."""
        try:
            async with async_session() as db:
                service = OrderService(db)
                orders, total = await service.get_orders(
                    user_id=request.user_id,
                    status=request.status if request.HasField("status") else None,
                    limit=request.limit,
                    offset=request.offset,
                )

                return async_session.ListOrdersResponse(
                    items=[self._order_to_response(order) for order in orders],
                    total=total,
                    limit=request.limit,
                    offset=request.offset,
                )

        except Exception as e:
            logger.error(f"Unexpected error: {e}")
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def UpdateOrderStatus(self, request, context):
        """Обновление статуса заявки (для Execution Service)."""
        try:
            async with async_session() as db:
                service = OrderService(db)
                await service.update_status(
                    order_id=request.order_id,
                    status=request.status,
                    filled_quantity=request.filled_quantity,
                )
                return empty_pb2.Empty()

        except ValueError as e:
            await context.abort(grpc.StatusCode.NOT_FOUND, str(e))
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def SubscribeOrders(self, request, context):
        """
        Server-side streaming для Long Polling.
        Клиент подписывается и получает обновления по заявкам.
        """
        user_id = request.user_id
        last_order_id = (
            request.last_order_id if request.HasField("last_order_id") else None
        )

        try:
            # Отправляем начальное состояние
            async with async_session() as db:
                service = OrderService(db)
                orders, _ = await service.get_orders(
                    user_id=user_id, limit=100, offset=0
                )

                for order in orders:
                    # Если указан last_order_id, отправляем только новые
                    if last_order_id and str(order.id) == last_order_id:
                        break

                    yield oms_pb2.OrderEvent(
                        event_type="ORDER_CREATED",
                        order=self._order_to_response(order),
                        timestamp=grpc.timestamp_pb2.Timestamp().FromDatetime(
                            order.created_at
                        ),
                    )

            # Подписываемся на Redis PubSub для новых событий
            pubsub = _redis_client.pubsub()
            channel = f"user:{user_id}:orders"
            await pubsub.subscribe(channel)

            try:
                while True:
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=30.0
                    )
                    if message:
                        # Новое событие от Redis
                        event_data = json.loads(message["data"])
                        yield oms_pb2.OrderEvent(
                            event_type=event_data["event_type"],
                            order=self._order_to_response(event_data["order"]),
                            timestamp=grpc.timestamp_pb2.Timestamp().FromDatetime(
                                datetime.fromisoformat(event_data["timestamp"])
                            ),
                        )
                    else:
                        # Таймаут 30 секунд — отправляем keepalive
                        yield oms_pb2.OrderEvent(
                            event_type="KEEPALIVE",
                            timestamp=grpc.timestamp_pb2.Timestamp().FromDatetime(
                                datetime.utcnow()
                            ),
                        )

            finally:
                await pubsub.unsubscribe(channel)

        except Exception as e:
            logger.error(f"Subscription error: {e}")
            await context.abort(grpc.StatusCode.INTERNAL, str(e))

    @staticmethod
    def _order_to_response(order):
        """Преобразует модель Order в gRPC ответ."""
        return oms_pb2.GetOrderResponse(
            order_id=str(order.id),
            user_id=str(order.user_id),
            symbol=order.symbol,
            side=order.side,
            order_type=order.order_type,
            price=order.price if order.price else None,
            quantity=float(order.quantity),
            filled_quantity=float(order.filled_quantity),
            status=order.status,
            created_at=timestamp_pb2.Timestamp().FromDatetime(order.created_at),
            updated_at=timestamp_pb2.Timestamp().FromDatetime(order.updated_at)
            if order.updated_at
            else None,
        )


async def serve() -> None:
    """Запуск gRPC сервера."""

    # Запускаем Kafka брокер
    await broker.start()
    logger.info("Kafka broker started")

    # Запускаем Outbox worker
    outbox_task = asyncio.create_task(outbox_worker())
    logger.info("Outbox worker started")

    # Настраиваем сервер с интерсепторами
    interceptors = [
        # AuthInterceptor(),
        # LoggingInterceptor(),
        # ErrorHandlingInterceptor(),
        # MetricsInterceptor(),
    ]

    server = grpc.aio.server(
        futures.ThreadPoolExecutor(max_workers=10), interceptors=interceptors
    )

    oms_pb2_grpc.add_OrderServiceServicer_to_server(OrderServiceServicer(), server)

    # Запускаем на порту
    listen_addr = f"[::]:{config.grpc_port}"
    server.add_insecure_port(listen_addr)
    logger.info(f"gRPC server started on {listen_addr}")

    # Health check для gRPC (используем стандартный health.proto)
    # (опционально)

    await server.start()

    try:
        await server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        outbox_task.cancel()
        await broker.close()
        await server.stop(5)
        logger.info("Shutdown complete")
