from contextlib import asynccontextmanager

from faststream import FastStream
from faststream.kafka import KafkaBroker
from faststream.kafka.annotations import ContextRepo
from loguru import logger

from app.config import config
from app.providers.redis_client import redis_client
from app.services.matching_engine import MatchingEngine

broker = KafkaBroker(
    config.kafka_bootstrap_servers,
    compression_type="gzip",
)

matching_engines = {}


@asynccontextmanager
async def lifespan(context: ContextRepo):
    """Управление жизненным циклом приложения."""
    logger.info(f"Starting {config.service_name}")

    # 1. Подключаем Redis
    await redis_client.connect()
    logger.info("Redis connected")

    # 2. Проверяем соединение с Kafka
    logger.info(f"Kafka bootstrap servers: {config.kafka_bootstrap_servers}")

    # 3. Инициализируем матчинг-движки для популярных символов (опционально)
    #    Можно предварительно загрузить стакан из Redis
    symbols = ["AAPL", "BTCUSD", "ETHUSD", "GOOGL"]  # из конфига
    for symbol in symbols:
        if symbol not in matching_engines:
            matching_engines[symbol] = MatchingEngine(symbol, broker=broker)
            logger.info(f"Matching engine initialized for {symbol}")

    # 4. Передаем контекст в брокер
    context.set_global("redis_client", redis_client)
    context.set_global("matching_engines", matching_engines)

    logger.info(f"Service {config.service_name} started successfully")

    yield

    # Остановка
    logger.info("Shutting down...")
    await redis_client.disconnect()
    logger.info("Redis disconnected")
    logger.info("Service stopped")


# Создаем FastStream приложение с брокером
app = FastStream(broker, lifespan=lifespan)
