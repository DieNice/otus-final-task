# app/redis_client.py
"""
Redis клиент для Execution Service.
Используется для идемпотентности (защита от дублей trade.executed).
"""

from loguru import logger
from redis.asyncio import Redis

from app.config import config


class ExecutionRedis:
    """Redis клиент для Execution Service."""

    def __init__(self):
        self._client: Redis | None = None
        self._connected = False

    async def connect(self) -> None:
        if self._connected:
            return
        try:
            self._client = Redis(
                host=config.redis_host,
                port=config.redis_port,
                db=config.redis_db,
                password=config.redis_password,
                username=config.redis_username,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5,
                retry_on_timeout=True,
            )
            await self._client.ping()
            self._connected = True
            logger.info(
                f"Connected to Redis at {config.redis_host}:{config.redis_port}"
            )
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise

    async def disconnect(self) -> None:
        if self._client:
            await self._client.close()
            self._connected = False

    async def ping(self) -> bool:
        if not self._connected:
            return False
        try:
            return await self._client.ping()
        except Exception:
            return False

    # ==================== IDEMPOTENCY ====================

    async def is_trade_processed(self, trade_id: str) -> bool:
        """
        Проверяет, была ли уже обработана сделка.
        """
        if not self._connected:
            await self.connect()

        try:
            key = f"execution:processed:{trade_id}"
            return await self._client.exists(key) > 0
        except Exception as e:
            logger.error(f"Failed to check trade processed: {e}")
            return False

    async def mark_trade_processed(self, trade_id: str) -> bool:
        """
        Отмечает сделку как обработанную.
        """
        if not self._connected:
            await self.connect()

        try:
            key = f"execution:processed:{trade_id}"
            await self._client.setex(key, config.idempotency_ttl_seconds, "done")
            return True
        except Exception as e:
            logger.error(f"Failed to mark trade processed: {e}")
            return False

    async def get_retry_count(self, trade_id: str) -> int:
        """
        Получает количество попыток обработки сделки.
        """
        if not self._connected:
            await self.connect()

        try:
            key = f"execution:retry:{trade_id}"
            count = await self._client.get(key)
            return int(count) if count else 0
        except Exception as e:
            logger.error(f"Failed to get retry count: {e}")
            return 0

    async def increment_retry_count(self, trade_id: str) -> int:
        """
        Увеличивает счетчик попыток.
        """
        if not self._connected:
            await self.connect()

        try:
            key = f"execution:retry:{trade_id}"
            new_count = await self._client.incr(key)
            await self._client.expire(key, 3600)  # 1 час
            return new_count
        except Exception as e:
            logger.error(f"Failed to increment retry count: {e}")
            return 0

    async def clear_retry_count(self, trade_id: str) -> bool:
        """
        Очищает счетчик попыток после успешной обработки.
        """
        if not self._connected:
            await self.connect()

        try:
            key = f"execution:retry:{trade_id}"
            await self._client.delete(key)
            return True
        except Exception as e:
            logger.error(f"Failed to clear retry count: {e}")
            return False


# Глобальный экземпляр
redis_client = ExecutionRedis()
