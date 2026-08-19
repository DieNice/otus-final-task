"""
Execution Service - FastStream приложение.
Слушает trade.executed, выполняет финализацию, публикует trade.finalized.
"""

from contextlib import asynccontextmanager

from faststream import FastStream
from faststream.kafka.annotations import ContextRepo
from loguru import logger

from app.config import config
from app.kafka_consumer import broker
from app.providers.grpc_client import account_client, oms_client
from app.providers.redis_client import redis_client


@asynccontextmanager
async def lifespan(context: ContextRepo):
    """Управление жизненным циклом приложения."""
    logger.info(f"Starting {config.service_name}")

    # 1. Подключаем Redis
    await redis_client.connect()
    logger.info("Redis connected")

    # 2. Подключаем gRPC клиенты
    await oms_client.connect()
    await account_client.connect()
    logger.info("gRPC clients connected")

    # 3. Передаем контекст
    context.set_global("redis_client", redis_client)
    context.set_global("oms_client", oms_client)
    context.set_global("account_client", account_client)

    logger.info(f"Service {config.service_name} started successfully")

    yield

    # Остановка
    logger.info("Shutting down...")
    await oms_client.disconnect()
    await account_client.disconnect()
    await redis_client.disconnect()
    logger.info("Service stopped")


# Создаем FastStream приложение
app = FastStream(broker, lifespan=lifespan)
