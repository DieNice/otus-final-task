"""
Redis клиент для OMS Service.

Функциональность:
1. Idempotency keys (защита от дублей)
2. Кеширование данных (балансы, справочники)
3. Управление сессиями (JWT)
4. Pub/Sub для Long Polling
5. Rate Limiting
6. Health check
"""

import json
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from app.config import config
from loguru import logger
from redis.asyncio import Redis
from redis.exceptions import ConnectionError, RedisError, TimeoutError


class RedisClient:
    """
    Обертка над Redis с поддержкой:
    - Idempotency keys
    - Кеширование
    - Pub/Sub
    - Счетчики (Rate Limiting)
    - Sorted Sets (для стакана)
    """

    def __init__(self):
        self._client: Redis | None = None
        self._connected = False
        self._pubsub: Redis | None = None

    async def connect(self) -> None:
        """Устанавливает соединение с Redis."""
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
                health_check_interval=30,
            )

            # Проверяем соединение
            await self._client.ping()
            self._connected = True
            logger.info(
                f"Connected to Redis at {config.redis_host}:{config.redis_port}"
            )

        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise

    async def disconnect(self) -> None:
        """Закрывает соединение с Redis."""
        if self._client:
            await self._client.close()
            self._connected = False
            logger.info("Disconnected from Redis")

    async def ping(self) -> bool:
        """Проверяет доступность Redis."""
        if not self._connected:
            return False
        try:
            return await self._client.ping()
        except Exception:
            return False

    # ==================== IDEMPOTENCY ====================

    async def set_idempotency_key(
        self, key: str, value: str, ttl_seconds: int = None
    ) -> bool:
        """
        Устанавливает ключ идемпотентности.

        Args:
            key: Уникальный ключ (обычно UUID от клиента)
            value: Значение для сохранения (order_id)
            ttl_seconds: Время жизни в секундах (по умолчанию из настроек)

        Returns:
            True если ключ был установлен (новый), False если уже существует
        """
        if not self._connected:
            await self.connect()

        ttl = ttl_seconds or config.idempotency_ttl_seconds

        try:
            # SETNX - установить, только если ключа нет
            result = await self._client.setnx(self._idempotency_key(key), value)
            if result:
                # Устанавливаем TTL только если ключ новый
                await self._client.expire(self._idempotency_key(key), ttl)
            return bool(result)

        except Exception as e:
            logger.error(f"Failed to set idempotency key: {e}")
            return False

    async def get_idempotency_key(self, key: str) -> str | None:
        """
        Получает значение по ключу идемпотентности.

        Args:
            key: Уникальный ключ

        Returns:
            Значение (order_id) или None если ключ не найден
        """
        if not self._connected:
            await self.connect()

        try:
            result = await self._client.get(self._idempotency_key(key))
            return result

        except Exception as e:
            logger.error(f"Failed to get idempotency key: {e}")
            return None

    async def delete_idempotency_key(self, key: str) -> bool:
        """
        Удаляет ключ идемпотентности.

        Args:
            key: Уникальный ключ

        Returns:
            True если ключ был удален
        """
        if not self._connected:
            await self.connect()

        try:
            deleted = await self._client.delete(self._idempotency_key(key))
            return bool(deleted)

        except Exception as e:
            logger.error(f"Failed to delete idempotency key: {e}")
            return False

    # ==================== CACHE ====================

    async def get_cache(self, key: str) -> Any | None:
        """
        Получает данные из кеша.

        Args:
            key: Ключ кеша

        Returns:
            Десериализованные данные или None
        """
        if not self._connected:
            await self.connect()

        try:
            data = await self._client.get(self._cache_key(key))
            if data:
                return json.loads(data)
            return None

        except json.JSONDecodeError:
            # Если данные не в JSON, возвращаем как строку
            return data
        except Exception as e:
            logger.error(f"Failed to get cache: {e}")
            return None

    async def set_cache(self, key: str, value: Any, ttl_seconds: int = 60) -> bool:
        """
        Сохраняет данные в кеш.

        Args:
            key: Ключ кеша
            value: Данные для сохранения
            ttl_seconds: Время жизни в секундах

        Returns:
            True если успешно
        """
        if not self._connected:
            await self.connect()

        try:
            # Сериализуем данные в JSON
            serialized = json.dumps(value, default=self._json_encoder)
            await self._client.setex(self._cache_key(key), ttl_seconds, serialized)
            return True

        except Exception as e:
            logger.error(f"Failed to set cache: {e}")
            return False

    async def delete_cache(self, key: str) -> bool:
        """
        Удаляет данные из кеша (инвалидация).

        Args:
            key: Ключ кеша

        Returns:
            True если успешно
        """
        if not self._connected:
            await self.connect()

        try:
            deleted = await self._client.delete(self._cache_key(key))
            return bool(deleted)

        except Exception as e:
            logger.error(f"Failed to delete cache: {e}")
            return False

    async def delete_cache_pattern(self, pattern: str) -> int:
        """
        Удаляет все ключи по шаблону.

        Args:
            pattern: Шаблон ключа (например, "user:123:*")

        Returns:
            Количество удаленных ключей
        """
        if not self._connected:
            await self.connect()

        try:
            keys = await self._client.keys(pattern)
            if keys:
                return await self._client.delete(*keys)
            return 0

        except Exception as e:
            logger.error(f"Failed to delete cache pattern: {e}")
            return 0

    # ==================== SESSION ====================

    async def set_session(
        self,
        user_id: str,
        token: str,
        ttl_seconds: int = 900,  # 15 минут
    ) -> bool:
        """
        Сохраняет сессию пользователя.

        Args:
            user_id: ID пользователя
            token: JWT токен
            ttl_seconds: Время жизни сессии

        Returns:
            True если успешно
        """
        if not self._connected:
            await self.connect()

        try:
            await self._client.setex(self._session_key(user_id), ttl_seconds, token)
            return True

        except Exception as e:
            logger.error(f"Failed to set session: {e}")
            return False

    async def get_session(self, user_id: str) -> str | None:
        """
        Получает сессию пользователя.

        Args:
            user_id: ID пользователя

        Returns:
            JWT токен или None
        """
        if not self._connected:
            await self.connect()

        try:
            return await self._client.get(self._session_key(user_id))

        except Exception as e:
            logger.error(f"Failed to get session: {e}")
            return None

    async def delete_session(self, user_id: str) -> bool:
        """
        Удаляет сессию пользователя (логаут).

        Args:
            user_id: ID пользователя

        Returns:
            True если успешно
        """
        if not self._connected:
            await self.connect()

        try:
            deleted = await self._client.delete(self._session_key(user_id))
            return bool(deleted)

        except Exception as e:
            logger.error(f"Failed to delete session: {e}")
            return False

    # ==================== RATE LIMITING ====================

    async def rate_limit(
        self, key: str, limit: int = 100, window_seconds: int = 60
    ) -> tuple[bool, int]:
        """
        Проверяет лимит запросов.

        Args:
            key: Уникальный ключ (user_id или IP)
            limit: Максимальное количество запросов
            window_seconds: Временное окно в секундах

        Returns:
            (разрешено, оставшееся количество)
        """
        if not self._connected:
            await self.connect()

        try:
            redis_key = self._rate_limit_key(key)
            current = await self._client.get(redis_key)

            if current is None:
                # Первый запрос
                await self._client.setex(redis_key, window_seconds, 1)
                return True, limit - 1

            count = int(current)
            if count >= limit:
                # Лимит превышен
                ttl = await self._client.ttl(redis_key)
                return False, 0

            # Инкрементим счетчик
            new_count = await self._client.incr(redis_key)
            return True, limit - new_count

        except Exception as e:
            logger.error(f"Failed to check rate limit: {e}")
            # При ошибке пропускаем (fail-open)
            return True, limit

    # ==================== PUB/SUB ====================

    async def publish(self, channel: str, message: Any) -> int:
        """
        Публикует сообщение в канал Pub/Sub.

        Args:
            channel: Имя канала
            message: Сообщение (будет сериализовано в JSON)

        Returns:
            Количество подписчиков, получивших сообщение
        """
        if not self._connected:
            await self.connect()

        try:
            serialized = json.dumps(message, default=self._json_encoder)
            return await self._client.publish(channel, serialized)

        except Exception as e:
            logger.error(f"Failed to publish message: {e}")
            return 0

    async def subscribe(self, channel: str):
        """
        Подписывается на канал Pub/Sub.

        Args:
            channel: Имя канала

        Returns:
            PubSub объект
        """
        if not self._connected:
            await self.connect()

        try:
            # Создаем отдельный клиент для Pub/Sub
            pubsub = self._client.pubsub()
            await pubsub.subscribe(channel)
            return pubsub

        except Exception as e:
            logger.error(f"Failed to subscribe to channel: {e}")
            raise

    # ==================== ORDER BOOK (Sorted Sets) ====================

    async def zadd(self, key: str, mapping: dict[str, float]) -> int:
        """
        Добавляет элементы в Sorted Set.

        Args:
            key: Ключ Sorted Set
            mapping: Словарь {member: score}

        Returns:
            Количество добавленных элементов
        """
        if not self._connected:
            await self.connect()

        try:
            return await self._client.zadd(key, mapping)

        except Exception as e:
            logger.error(f"Failed to zadd: {e}")
            return 0

    async def zrange(
        self, key: str, start: int, stop: int, withscores: bool = False
    ) -> list[str | tuple]:
        """
        Получает элементы из Sorted Set по индексу.

        Args:
            key: Ключ Sorted Set
            start: Начальный индекс
            stop: Конечный индекс
            withscores: Включать ли scores в ответ

        Returns:
            Список элементов
        """
        if not self._connected:
            await self.connect()

        try:
            return await self._client.zrange(key, start, stop, withscores=withscores)

        except Exception as e:
            logger.error(f"Failed to zrange: {e}")
            return []

    async def zrem(self, key: str, *members) -> int:
        """
        Удаляет элементы из Sorted Set.

        Args:
            key: Ключ Sorted Set
            *members: Элементы для удаления

        Returns:
            Количество удаленных элементов
        """
        if not self._connected:
            await self.connect()

        try:
            return await self._client.zrem(key, *members)

        except Exception as e:
            logger.error(f"Failed to zrem: {e}")
            return 0

    async def zscore(self, key: str, member: str) -> float | None:
        """
        Получает score элемента в Sorted Set.

        Args:
            key: Ключ Sorted Set
            member: Элемент

        Returns:
            Score элемента или None
        """
        if not self._connected:
            await self.connect()

        try:
            return await self._client.zscore(key, member)

        except Exception as e:
            logger.error(f"Failed to zscore: {e}")
            return None

    async def zcard(self, key: str) -> int:
        """
        Получает количество элементов в Sorted Set.

        Args:
            key: Ключ Sorted Set

        Returns:
            Количество элементов
        """
        if not self._connected:
            await self.connect()

        try:
            return await self._client.zcard(key)

        except Exception as e:
            logger.error(f"Failed to zcard: {e}")
            return 0

    # ==================== PRIVATE METHODS ====================

    @staticmethod
    def _idempotency_key(key: str) -> str:
        """Формирует ключ для идемпотентности."""
        return f"idempotency:{key}"

    @staticmethod
    def _cache_key(key: str) -> str:
        """Формирует ключ для кеша."""
        return f"cache:{key}"

    @staticmethod
    def _session_key(user_id: str) -> str:
        """Формирует ключ для сессии."""
        return f"session:{user_id}"

    @staticmethod
    def _rate_limit_key(key: str) -> str:
        """Формирует ключ для rate limiting."""
        return f"rate_limit:{key}"

    @staticmethod
    def _json_encoder(obj):
        """Кастомный JSON-кодер."""
        if isinstance(obj, Decimal):
            return float(obj)
        if isinstance(obj, UUID):
            return str(obj)
        if isinstance(obj, datetime):
            return obj.isoformat()
        if hasattr(obj, "__dict__"):
            return obj.__dict__
        raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


# ==================== ГЛОБАЛЬНЫЙ ЭКЗЕМПЛЯР ====================

_redis_client = RedisClient()


async def get_redis() -> Redis:
    """Возвращает экземпляр Redis клиента."""
    await _redis_client.connect()
    return _redis_client._client


async def set_idempotency_key(key: str, value: str, ttl_seconds: int = None) -> bool:
    """
    Устанавливает ключ идемпотентности.
    """
    return await _redis_client.set_idempotency_key(key, value, ttl_seconds)


async def get_idempotency_key(key: str) -> str | None:
    """
    Получает значение по ключу идемпотентности.
    """
    return await _redis_client.get_idempotency_key(key)


async def delete_idempotency_key(key: str) -> bool:
    """
    Удаляет ключ идемпотентности.
    """
    return await _redis_client.delete_idempotency_key(key)


# ==================== ДЛЯ СОВМЕСТИМОСТИ ====================


# Прямые функции-обертки для удобства
async def redis_ping() -> bool:
    """Проверяет доступность Redis."""
    return await _redis_client.ping()


async def redis_get(key: str) -> str | None:
    """Получает значение из Redis."""
    if not _redis_client._connected:
        await _redis_client.connect()
    return await _redis_client._client.get(key)


async def redis_setex(key: str, ttl: int, value: str) -> bool:
    """Устанавливает значение с TTL."""
    if not _redis_client._connected:
        await _redis_client.connect()
    try:
        await _redis_client._client.setex(key, ttl, value)
        return True
    except Exception:
        return False


async def redis_delete(key: str) -> bool:
    """Удаляет ключ."""
    if not _redis_client._connected:
        await _redis_client.connect()
    try:
        deleted = await _redis_client._client.delete(key)
        return bool(deleted)
    except Exception:
        return False


async def redis_publish(channel: str, message: Any) -> int:
    """Публикует сообщение в канал."""
    return await _redis_client.publish(channel, message)


async def redis_subscribe(channel: str):
    """Подписывается на канал."""
    return await _redis_client.subscribe(channel)
