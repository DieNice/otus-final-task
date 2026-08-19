# app/redis_client.py
from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.config import config
from loguru import logger
from redis.asyncio import Redis


class RedisClient:
    """Redis клиент для кеширования балансов."""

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

    async def get_balance_cache(self, user_id: str, currency: str) -> dict | None:
        """Получает кеш баланса пользователя."""
        if not self._connected:
            await self.connect()
        try:
            key = f"balance:{user_id}:{currency}"
            data = await self._client.get(key)
            if data:
                return json.loads(data)
            return None
        except Exception as e:
            logger.error(f"Failed to get balance cache: {e}")
            return None

    async def set_balance_cache(
        self, user_id: str, currency: str, data: dict, ttl: int | None = None
    ) -> bool:
        """Сохраняет кеш баланса пользователя."""
        if not self._connected:
            await self.connect()
        try:
            key = f"balance:{user_id}:{currency}"
            ttl = ttl or config.CACHE_TTL_SECONDS
            await self._client.setex(
                key, ttl, json.dumps(data, default=self._json_encoder)
            )
            return True
        except Exception as e:
            logger.error(f"Failed to set balance cache: {e}")
            return False

    async def invalidate_balance_cache(
        self, user_id: str, currency: str | None = None
    ) -> bool:
        """Инвалидирует кеш баланса пользователя."""
        if not self._connected:
            await self.connect()
        try:
            if currency:
                key = f"balance:{user_id}:{currency}"
                await self._client.delete(key)
            else:
                # Инвалидируем все валюты пользователя
                pattern = f"balance:{user_id}:*"
                keys = await self._client.keys(pattern)
                if keys:
                    await self._client.delete(*keys)
            return True
        except Exception as e:
            logger.error(f"Failed to invalidate balance cache: {e}")
            return False

    async def set_idempotency_key(self, key: str, value: str) -> bool:
        """Устанавливает ключ идемпотентности."""
        if not self._connected:
            await self.connect()
        try:
            redis_key = f"idempotency:{key}"
            result = await self._client.setnx(redis_key, value)
            if result:
                await self._client.expire(redis_key, config.IDEMPOTENCY_TTL_SECONDS)
            return bool(result)
        except Exception as e:
            logger.error(f"Failed to set idempotency key: {e}")
            return False

    async def get_idempotency_key(self, key: str) -> str | None:
        """Получает ключ идемпотентности."""
        if not self._connected:
            await self.connect()
        try:
            key = await self._client.get(f"idempotency:{key}")
            return key
        except Exception as e:
            logger.error(f"Failed to get idempotency key: {e}")
            return None

    @staticmethod
    def _json_encoder(obj):
        if isinstance(obj, Decimal):
            return float(obj)
        if isinstance(obj, UUID):
            return str(obj)
        if isinstance(obj, datetime):
            return obj.isoformat()
        raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


# Глобальный экземпляр
redis_client = RedisClient()


async def get_redis() -> Redis:
    """Возвращает Redis клиент."""
    await redis_client.connect()
    return redis_client._client
