"""
Redis клиент для Order Book Service.
Специализирован для работы со стаканом заявок (Order Book).

Использует Redis Sorted Sets для хранения:
- bids: {order_id: price} — покупатели (чем выше цена, тем выше приоритет)
- asks: {order_id: price} — продавцы (чем ниже цена, тем выше приоритет)

Дополнительно:
- order:{order_id} — детали заявки (JSON)
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from app.config import config
from loguru import logger
from redis.asyncio import Redis


class OrderBookRedis:
    """
    Redis клиент для стакана заявок.
    """

    def __init__(self):
        self._client: Redis | None = None
        self._connected = False
        self._pubsub = None

    # ==================== УПРАВЛЕНИЕ СОЕДИНЕНИЕМ ====================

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
                f"Connected to Redis at {config.redis_host}:{config.redis_port} "
                f"(DB: {config.redis_db})"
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
        except Exception as e:
            logger.error(f"Redis ping failed: {e}")
            return False

    # ==================== КЛЮЧИ ====================

    @staticmethod
    def _bids_key(symbol: str) -> str:
        """Ключ для Sorted Set с заявками на покупку."""
        return f"orderbook:{symbol}:bids"

    @staticmethod
    def _asks_key(symbol: str) -> str:
        """Ключ для Sorted Set с заявками на продажу."""
        return f"orderbook:{symbol}:asks"

    @staticmethod
    def _order_key(order_id: str) -> str:
        """Ключ для данных заявки."""
        return f"order:{order_id}"

    @staticmethod
    def _symbols_key() -> str:
        """Ключ для множества активных символов."""
        return "orderbook:symbols"

    # ==================== УПРАВЛЕНИЕ СИМВОЛАМИ ====================

    async def add_symbol(self, symbol: str) -> None:
        """Добавляет символ в список активных."""
        if not self._connected:
            await self.connect()

        try:
            await self._client.sadd(self._symbols_key(), symbol)
        except Exception as e:
            logger.error(f"Failed to add symbol {symbol}: {e}")

    async def get_symbols(self) -> list[str]:
        """Возвращает список активных символов."""
        if not self._connected:
            await self.connect()

        try:
            return list(await self._client.smembers(self._symbols_key()))
        except Exception as e:
            logger.error(f"Failed to get symbols: {e}")
            return []

    async def remove_symbol(self, symbol: str) -> None:
        """Удаляет символ из списка активных."""
        if not self._connected:
            await self.connect()

        try:
            await self._client.srem(self._symbols_key(), symbol)
        except Exception as e:
            logger.error(f"Failed to remove symbol {symbol}: {e}")

    # ==================== ДОБАВЛЕНИЕ ЗАЯВКИ ====================

    async def add_order(
        self,
        order_id: str,
        symbol: str,
        side: str,
        price: float,
        quantity: float,
        user_id: str,
        order_type: str,
        filled_quantity: float = 0.0,
        ttl: int = 86400,  # 24 часа
    ) -> bool:
        """
        Добавляет заявку в стакан.

        Args:
            order_id: ID заявки
            symbol: Тикер (AAPL, BTCUSD, etc.)
            side: BUY или SELL
            price: Цена заявки
            quantity: Общее количество
            user_id: ID пользователя
            order_type: LIMIT или MARKET
            filled_quantity: Уже исполненное количество
            ttl: Время жизни заявки в секундах (по умолчанию 24 часа)

        Returns:
            True если успешно
        """
        if not self._connected:
            await self.connect()

        try:
            # 1. Сохраняем данные заявки
            order_data = {
                "order_id": order_id,
                "symbol": symbol,
                "side": side,
                "price": price,
                "quantity": quantity,
                "user_id": user_id,
                "order_type": order_type,
                "filled_quantity": filled_quantity,
                "created_at": datetime.utcnow().isoformat(),
            }

            await self._client.setex(
                self._order_key(order_id), ttl, json.dumps(order_data)
            )

            # 2. Добавляем в Sorted Set
            if side == "BUY":
                key = self._bids_key(symbol)
                # Для Bids: чем выше цена, тем выше приоритет (ZREVRANGE)
                await self._client.zadd(key, {order_id: price})
            else:
                key = self._asks_key(symbol)
                # Для Asks: чем ниже цена, тем выше приоритет (ZRANGE)
                await self._client.zadd(key, {order_id: price})

            # 3. Добавляем символ в список активных
            await self.add_symbol(symbol)

            logger.debug(
                "Order added to book",
                order_id=order_id,
                symbol=symbol,
                side=side,
                price=price,
                quantity=quantity,
            )
            return True

        except Exception as e:
            logger.error(f"Failed to add order to book: {e}", exc_info=True)
            return False

    # ==================== УДАЛЕНИЕ ЗАЯВКИ ====================

    async def remove_order(self, order_id: str, symbol: str, side: str) -> bool:
        """
        Удаляет заявку из стакана.

        Args:
            order_id: ID заявки
            symbol: Тикер
            side: BUY или SELL

        Returns:
            True если заявка была удалена
        """
        if not self._connected:
            await self.connect()

        try:
            # 1. Удаляем из Sorted Set
            if side == "BUY":
                key = self._bids_key(symbol)
            else:
                key = self._asks_key(symbol)

            removed = await self._client.zrem(key, order_id)

            # 2. Удаляем данные заявки
            await self._client.delete(self._order_key(order_id))

            if removed:
                logger.debug(
                    "Order removed from book",
                    order_id=order_id,
                    symbol=symbol,
                    side=side,
                )

            return bool(removed)

        except Exception as e:
            logger.error(f"Failed to remove order from book: {e}", exc_info=True)
            return False

    # ==================== ПОЛУЧЕНИЕ ЗАЯВКИ ====================

    async def get_order(self, order_id: str) -> dict[str, Any] | None:
        """
        Получает данные заявки.

        Args:
            order_id: ID заявки

        Returns:
            Словарь с данными заявки или None
        """
        if not self._connected:
            await self.connect()

        try:
            data = await self._client.get(self._order_key(order_id))
            if data:
                return json.loads(data)
            return None

        except Exception as e:
            logger.error(f"Failed to get order {order_id}: {e}")
            return None

    async def get_order_batch(self, order_ids: list[str]) -> dict[str, dict | None]:
        """
        Получает данные нескольких заявок.

        Args:
            order_ids: Список ID заявок

        Returns:
            Словарь {order_id: order_data}
        """
        if not self._connected:
            await self.connect()

        try:
            keys = [self._order_key(oid) for oid in order_ids]
            values = await self._client.mget(keys)

            result = {}
            for oid, value in zip(order_ids, values):
                if value:
                    result[oid] = json.loads(value)
                else:
                    result[oid] = None

            return result

        except Exception as e:
            logger.error(f"Failed to get orders batch: {e}")
            return {oid: None for oid in order_ids}

    async def update_order_quantity(
        self, order_id: str, filled_quantity: float, quantity: float
    ) -> bool:
        """
        Обновляет количество исполненной части заявки.

        Args:
            order_id: ID заявки
            filled_quantity: Новое исполненное количество
            quantity: Общее количество (может не меняться)

        Returns:
            True если успешно
        """
        if not self._connected:
            await self.connect()

        try:
            order_data = await self.get_order(order_id)
            if not order_data:
                logger.warning(f"Order {order_id} not found for update")
                return False

            order_data["filled_quantity"] = filled_quantity
            order_data["quantity"] = quantity

            # Сохраняем обновленные данные
            await self._client.setex(
                self._order_key(order_id), 86400, json.dumps(order_data)
            )

            logger.debug(
                "Order quantity updated",
                order_id=order_id,
                filled_quantity=filled_quantity,
                quantity=quantity,
            )
            return True

        except Exception as e:
            logger.error(f"Failed to update order quantity: {e}", exc_info=True)
            return False

    # ==================== ПОИСК ВСТРЕЧНЫХ ЗАЯВОК ====================

    async def find_matching_order(
        self,
        symbol: str,
        side: str,
        price: float,
        quantity: float,
        exclude_order_id: str | None = None,
    ) -> dict[str, Any] | None:
        """
        Находит лучшую встречную заявку.

        Для BUY: ищем SELL с самой низкой ценой (<= price)
        Для SELL: ищем BUY с самой высокой ценой (>= price)

        Args:
            symbol: Тикер
            side: Сторона искомой заявки (BUY или SELL)
            price: Лимитная цена для поиска
            quantity: Количество для исполнения
            exclude_order_id: ID заявки, которую нужно исключить

        Returns:
            Словарь с данными встречной заявки или None
        """
        if not self._connected:
            await self.connect()

        try:
            if side == "BUY":
                # Ищем SELL с ценой <= price (самые дешевые)
                key = self._asks_key(symbol)
                # ZRANGEBYSCORE: от -inf до price, берем первую (самую низкую цену)
                result = await self._client.zrangebyscore(
                    key, "-inf", price, start=0, num=1, withscores=True
                )

                if not result:
                    return None

                order_id, match_price = result[0]

                # Исключаем ту же заявку
                if exclude_order_id and order_id == exclude_order_id:
                    return None

                # Получаем данные заявки
                order_data = await self.get_order(order_id)
                if not order_data:
                    await self._client.zrem(key, order_id)
                    return None

                remaining = order_data["quantity"] - order_data["filled_quantity"]
                if remaining <= 0:
                    await self._client.zrem(key, order_id)
                    return None

                return {
                    "order_id": order_id,
                    "user_id": order_data["user_id"],
                    "price": match_price,
                    "quantity": order_data["quantity"],
                    "filled_quantity": order_data["filled_quantity"],
                    "side": order_data["side"],
                    "order_type": order_data["order_type"],
                    "symbol": order_data["symbol"],
                    "remaining": remaining,
                }

            else:  # SELL
                # Ищем BUY с ценой >= price (самые дорогие)
                key = self._bids_key(symbol)
                # ZREVRANGEBYSCORE: от price до +inf, берем первую (самую высокую цену)
                result = await self._client.zrevrangebyscore(
                    key, "+inf", price, start=0, num=1, withscores=True
                )

                if not result:
                    return None

                order_id, match_price = result[0]

                if exclude_order_id and order_id == exclude_order_id:
                    return None

                order_data = await self.get_order(order_id)
                if not order_data:
                    await self._client.zrem(key, order_id)
                    return None

                remaining = order_data["quantity"] - order_data["filled_quantity"]
                if remaining <= 0:
                    await self._client.zrem(key, order_id)
                    return None

                return {
                    "order_id": order_id,
                    "user_id": order_data["user_id"],
                    "price": match_price,
                    "quantity": order_data["quantity"],
                    "filled_quantity": order_data["filled_quantity"],
                    "side": order_data["side"],
                    "order_type": order_data["order_type"],
                    "symbol": order_data["symbol"],
                    "remaining": remaining,
                }

        except Exception as e:
            logger.error(f"Failed to find matching order: {e}", exc_info=True)
            return None

    async def find_best_bid(self, symbol: str) -> dict[str, Any] | None:
        """
        Находит лучшую цену покупки (максимальный Bid).
        """
        if not self._connected:
            await self.connect()

        try:
            key = self._bids_key(symbol)
            result = await self._client.zrevrange(key, 0, 0, withscores=True)

            if not result:
                return None

            order_id, price = result[0]
            order_data = await self.get_order(order_id)

            if not order_data:
                await self._client.zrem(key, order_id)
                return None

            remaining = order_data["quantity"] - order_data["filled_quantity"]
            if remaining <= 0:
                await self._client.zrem(key, order_id)
                return None

            return {
                "price": price,
                "quantity": remaining,
                "order_id": order_id,
                "user_id": order_data["user_id"],
            }

        except Exception as e:
            logger.error(f"Failed to find best bid: {e}")
            return None

    async def find_best_ask(self, symbol: str) -> dict[str, Any] | None:
        """
        Находит лучшую цену продажи (минимальный Ask).
        """
        if not self._connected:
            await self.connect()

        try:
            key = self._asks_key(symbol)
            result = await self._client.zrange(key, 0, 0, withscores=True)

            if not result:
                return None

            order_id, price = result[0]
            order_data = await self.get_order(order_id)

            if not order_data:
                await self._client.zrem(key, order_id)
                return None

            remaining = order_data["quantity"] - order_data["filled_quantity"]
            if remaining <= 0:
                await self._client.zrem(key, order_id)
                return None

            return {
                "price": price,
                "quantity": remaining,
                "order_id": order_id,
                "user_id": order_data["user_id"],
            }

        except Exception as e:
            logger.error(f"Failed to find best ask: {e}")
            return None

    # ==================== ПОЛУЧЕНИЕ СТАКАНА ====================

    async def get_order_book(self, symbol: str, depth: int = 10) -> dict[str, Any]:
        """
        Получает текущий стакан заявок.

        Args:
            symbol: Тикер
            depth: Глубина стакана

        Returns:
            Словарь с bids и asks
        """
        if not self._connected:
            await self.connect()

        try:
            bids_key = self._bids_key(symbol)
            asks_key = self._asks_key(symbol)

            # Получаем Bids (по убыванию цены)
            bids_raw = await self._client.zrevrange(
                bids_key, 0, depth - 1, withscores=True
            )

            # Получаем Asks (по возрастанию цены)
            asks_raw = await self._client.zrange(
                asks_key, 0, depth - 1, withscores=True
            )

            # Собираем данные с учетом остатков
            bids = []
            for order_id, price in bids_raw:
                order_data = await self.get_order(order_id)
                if order_data:
                    remaining = order_data["quantity"] - order_data["filled_quantity"]
                    if remaining > 0:
                        bids.append(
                            {
                                "price": price,
                                "quantity": remaining,
                                "order_id": order_id,
                            }
                        )

            asks = []
            for order_id, price in asks_raw:
                order_data = await self.get_order(order_id)
                if order_data:
                    remaining = order_data["quantity"] - order_data["filled_quantity"]
                    if remaining > 0:
                        asks.append(
                            {
                                "price": price,
                                "quantity": remaining,
                                "order_id": order_id,
                            }
                        )

            return {
                "symbol": symbol,
                "bids": bids,
                "asks": asks,
                "timestamp": datetime.utcnow().isoformat(),
            }

        except Exception as e:
            logger.error(f"Failed to get order book: {e}", exc_info=True)
            return {"symbol": symbol, "bids": [], "asks": []}

    # ==================== СТАТИСТИКА ====================

    async def get_order_count(self, symbol: str) -> dict[str, int]:
        """
        Получает количество заявок в стакане.
        """
        if not self._connected:
            await self.connect()

        try:
            bids_count = await self._client.zcard(self._bids_key(symbol))
            asks_count = await self._client.zcard(self._asks_key(symbol))

            return {
                "bids": bids_count,
                "asks": asks_count,
                "total": bids_count + asks_count,
            }

        except Exception as e:
            logger.error(f"Failed to get order count: {e}")
            return {"bids": 0, "asks": 0, "total": 0}

    async def get_total_volume(self, symbol: str) -> dict[str, float]:
        """
        Получает суммарный объем заявок в стакане.
        """
        if not self._connected:
            await self.connect()

        try:
            # Получаем все заявки
            bids_ids = await self._client.zrange(self._bids_key(symbol), 0, -1)
            asks_ids = await self._client.zrange(self._asks_key(symbol), 0, -1)

            bid_volume = 0.0
            ask_volume = 0.0

            # Получаем данные всех заявок за один запрос
            all_ids = list(bids_ids) + list(asks_ids)
            order_data = await self.get_order_batch(all_ids)

            for oid in bids_ids:
                data = order_data.get(oid)
                if data:
                    bid_volume += data["quantity"] - data["filled_quantity"]

            for oid in asks_ids:
                data = order_data.get(oid)
                if data:
                    ask_volume += data["quantity"] - data["filled_quantity"]

            return {
                "bid_volume": bid_volume,
                "ask_volume": ask_volume,
                "total": bid_volume + ask_volume,
            }

        except Exception as e:
            logger.error(f"Failed to get total volume: {e}")
            return {"bid_volume": 0, "ask_volume": 0, "total": 0}

    # ==================== ОЧИСТКА ====================

    async def clear_symbol(self, symbol: str) -> None:
        """
        Очищает стакан для символа.
        """
        if not self._connected:
            await self.connect()

        try:
            # Получаем все заявки
            bids = await self._client.zrange(self._bids_key(symbol), 0, -1)
            asks = await self._client.zrange(self._asks_key(symbol), 0, -1)

            # Удаляем данные заявок
            for order_id in bids + asks:
                await self._client.delete(self._order_key(order_id))

            # Удаляем Sorted Sets
            await self._client.delete(self._bids_key(symbol))
            await self._client.delete(self._asks_key(symbol))

            # Удаляем символ из списка активных
            await self.remove_symbol(symbol)

            logger.info(f"Order book cleared for {symbol}")

        except Exception as e:
            logger.error(f"Failed to clear order book: {e}", exc_info=True)

    async def clear_all(self) -> None:
        """
        Очищает все стаканы.
        """
        if not self._connected:
            await self.connect()

        try:
            symbols = await self.get_symbols()
            for symbol in symbols:
                await self.clear_symbol(symbol)

            logger.info("All order books cleared")

        except Exception as e:
            logger.error(f"Failed to clear all order books: {e}", exc_info=True)

    # ==================== PUB/SUB ДЛЯ ОБНОВЛЕНИЙ ====================

    async def publish_order_update(
        self, symbol: str, event_type: str, data: dict[str, Any]
    ) -> int:
        """
        Публикует обновление стакана через Pub/Sub.
        Используется для Long Polling.
        """
        if not self._connected:
            await self.connect()

        try:
            message = json.dumps(
                {
                    "event_type": event_type,
                    "symbol": symbol,
                    "data": data,
                    "timestamp": datetime.utcnow().isoformat(),
                }
            )
            subscribers = await self._client.publish(
                f"orderbook:{symbol}:updates", message
            )
            return subscribers

        except Exception as e:
            logger.error(f"Failed to publish order update: {e}")
            return 0

    async def subscribe_order_updates(self, symbol: str):
        """
        Подписывается на обновления стакана для символа.
        """
        if not self._connected:
            await self.connect()

        try:
            pubsub = self._client.pubsub()
            await pubsub.subscribe(f"orderbook:{symbol}:updates")
            return pubsub

        except Exception as e:
            logger.error(f"Failed to subscribe to updates: {e}")
            raise


# ==================== ГЛОБАЛЬНЫЙ ЭКЗЕМПЛЯР ====================

redis_client = OrderBookRedis()


# ==================== ФУНКЦИИ ДЛЯ УПРАВЛЕНИЯ ====================


async def get_redis() -> Redis:
    """Возвращает Redis клиент."""
    await redis_client.connect()
    return redis_client._client


async def close_redis() -> None:
    """Закрывает Redis клиент."""
    await redis_client.disconnect()


# ==================== ИНИЦИАЛИЗАЦИЯ ====================


async def init_redis():
    """Инициализирует Redis при старте сервиса."""
    await redis_client.connect()
    logger.info("Redis client initialized")


# ==================== ДЛЯ ОТЛАДКИ ====================


async def print_order_book(symbol: str, depth: int = 5):
    """Отладочная функция для печати стакана."""
    orderbook = await redis_client.get_order_book(symbol, depth)

    print(f"\n=== Order Book: {symbol} ===")
    print("BIDS:")
    for bid in orderbook["bids"][:depth]:
        print(f"  {bid['price']:.2f}  x  {bid['quantity']:.4f}")

    print("ASKS:")
    for ask in orderbook["asks"][:depth]:
        print(f"  {ask['price']:.2f}  x  {ask['quantity']:.4f}")
    print("=" * 30)
