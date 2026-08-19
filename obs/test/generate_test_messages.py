#!/usr/bin/env python3
"""
Скрипт для генерации тестовых сообщений в Kafka.
Используется для проверки работоспособности Order Book Service.

Сценарии:
1. LIMIT ордер на покупку (без встречной заявки) → добавляется в стакан
2. LIMIT ордер на продажу (без встречной заявки) → добавляется в стакан
3. LIMIT ордер на покупку (с полным матчингом) → исполняется полностью
4. LIMIT ордер на продажу (с полным матчингом) → исполняется полностью
5. Частичный матчинг (5 из 10)
6. MARKET ордер на покупку
7. MARKET ордер на продажу
8. Отмена заявки
9. Множественные заявки (стресс-тест)
10. Ошибка: некорректная заявка (без цены для LIMIT)
"""

import argparse
import asyncio
import json
import random
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional

from aiokafka import AIOKafkaProducer

# ==================== КОНФИГУРАЦИЯ ====================

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
ORDER_CREATED_TOPIC = "order.created"
ORDER_CANCELLED_TOPIC = "order.cancelled"


# ==================== ГЕНЕРАТОРЫ СООБЩЕНИЙ ====================


class OrderGenerator:
    """Генератор тестовых заявок."""

    def __init__(self):
        self.order_counter = 0

    def generate_order(
        self,
        symbol: str = "AAPL",
        side: str = "BUY",
        order_type: str = "LIMIT",
        price: Optional[float] = None,
        quantity: Optional[float] = None,
        user_id: Optional[str] = None,
        status: str = "PENDING",
    ) -> Dict[str, Any]:
        """
        Генерирует заявку с заданными параметрами или случайными.
        """
        self.order_counter += 1

        if user_id is None:
            user_id = f"user-{random.randint(1, 1000)}"

        if quantity is None:
            quantity = round(random.uniform(0.1, 100), 2)

        if order_type == "LIMIT":
            if price is None:
                price = round(random.uniform(50, 500), 2)
        else:
            price = 0.0

        return {
            "order_id": f"test-order-{self.order_counter:06d}-{uuid.uuid4().hex[:8]}",
            "user_id": user_id,
            "symbol": symbol,
            "side": side,
            "order_type": order_type,
            "price": price,
            "quantity": quantity,
            "status": status,
            "timestamp": datetime.utcnow().isoformat(),
        }


class ScenarioGenerator:
    """Генератор различных сценариев тестирования."""

    def __init__(self):
        self.generator = OrderGenerator()
        self.orders_in_book: List[Dict] = []  # Для сценариев с матчингом

    # ==================== СЦЕНАРИЙ 1: LIMIT BUY (без матчинга) ====================

    def scenario_limit_buy_no_match(self, symbol: str = "AAPL") -> List[Dict]:
        """
        Сценарий 1: LIMIT ордер на покупку без встречной заявки.
        → Заявка добавляется в стакан.
        """
        order = self.generator.generate_order(
            symbol=symbol,
            side="BUY",
            order_type="LIMIT",
            price=random.uniform(100, 200),
            quantity=random.uniform(1, 50),
        )
        return [order]

    # ==================== СЦЕНАРИЙ 2: LIMIT SELL (без матчинга) ====================

    def scenario_limit_sell_no_match(self, symbol: str = "AAPL") -> List[Dict]:
        """
        Сценарий 2: LIMIT ордер на продажу без встречной заявки.
        → Заявка добавляется в стакан.
        """
        order = self.generator.generate_order(
            symbol=symbol,
            side="SELL",
            order_type="LIMIT",
            price=random.uniform(200, 300),
            quantity=random.uniform(1, 50),
        )
        return [order]

    # ==================== СЦЕНАРИЙ 3: FULL MATCH BUY ====================

    def scenario_full_match_buy(self, symbol: str = "AAPL") -> List[Dict]:
        """
        Сценарий 3: LIMIT ордер на покупку с полным матчингом.
        1. Сначала создаем SELL заявку
        2. Затем BUY заявку по той же цене
        → Обе заявки исполняются полностью.
        """
        price = round(random.uniform(100, 200), 2)
        quantity = round(random.uniform(1, 50), 2)

        sell_order = self.generator.generate_order(
            symbol=symbol,
            side="SELL",
            order_type="LIMIT",
            price=price,
            quantity=quantity,
        )

        buy_order = self.generator.generate_order(
            symbol=symbol,
            side="BUY",
            order_type="LIMIT",
            price=price,
            quantity=quantity,
        )

        return [sell_order, buy_order]

    # ==================== СЦЕНАРИЙ 4: FULL MATCH SELL ====================

    def scenario_full_match_sell(self, symbol: str = "AAPL") -> List[Dict]:
        """
        Сценарий 4: LIMIT ордер на продажу с полным матчингом.
        1. Сначала создаем BUY заявку
        2. Затем SELL заявку по той же цене
        → Обе заявки исполняются полностью.
        """
        price = round(random.uniform(100, 200), 2)
        quantity = round(random.uniform(1, 50), 2)

        buy_order = self.generator.generate_order(
            symbol=symbol,
            side="BUY",
            order_type="LIMIT",
            price=price,
            quantity=quantity,
        )

        sell_order = self.generator.generate_order(
            symbol=symbol,
            side="SELL",
            order_type="LIMIT",
            price=price,
            quantity=quantity,
        )

        return [buy_order, sell_order]

    # ==================== СЦЕНАРИЙ 5: PARTIAL MATCH ====================

    def scenario_partial_match(self, symbol: str = "AAPL") -> List[Dict]:
        """
        Сценарий 5: Частичный матчинг (5 из 10).
        1. SELL заявка на 5 штук
        2. BUY заявка на 10 штук по той же цене
        → Исполняется 5 штук, остаток 5 добавляется в стакан.
        """
        price = round(random.uniform(100, 200), 2)

        sell_order = self.generator.generate_order(
            symbol=symbol, side="SELL", order_type="LIMIT", price=price, quantity=5.0
        )

        buy_order = self.generator.generate_order(
            symbol=symbol, side="BUY", order_type="LIMIT", price=price, quantity=10.0
        )

        return [sell_order, buy_order]

    # ==================== СЦЕНАРИЙ 6: MARKET BUY ====================

    def scenario_market_buy(self, symbol: str = "AAPL") -> List[Dict]:
        """
        Сценарий 6: MARKET ордер на покупку.
        1. Создаем SELL заявку в стакане
        2. MARKET BUY заявка исполняется по цене SELL
        """
        price = round(random.uniform(100, 200), 2)
        quantity = round(random.uniform(1, 10), 2)

        sell_order = self.generator.generate_order(
            symbol=symbol,
            side="SELL",
            order_type="LIMIT",
            price=price,
            quantity=quantity,
        )

        market_buy = self.generator.generate_order(
            symbol=symbol, side="BUY", order_type="MARKET", price=0.0, quantity=quantity
        )

        return [sell_order, market_buy]

    # ==================== СЦЕНАРИЙ 7: MARKET SELL ====================

    def scenario_market_sell(self, symbol: str = "AAPL") -> List[Dict]:
        """
        Сценарий 7: MARKET ордер на продажу.
        1. Создаем BUY заявку в стакане
        2. MARKET SELL заявка исполняется по цене BUY
        """
        price = round(random.uniform(100, 200), 2)
        quantity = round(random.uniform(1, 10), 2)

        buy_order = self.generator.generate_order(
            symbol=symbol,
            side="BUY",
            order_type="LIMIT",
            price=price,
            quantity=quantity,
        )

        market_sell = self.generator.generate_order(
            symbol=symbol,
            side="SELL",
            order_type="MARKET",
            price=0.0,
            quantity=quantity,
        )

        return [buy_order, market_sell]

    # ==================== СЦЕНАРИЙ 8: CANCEL ORDER ====================

    def scenario_cancel_order(self, symbol: str = "AAPL") -> Dict:
        """
        Сценарий 8: Отмена заявки.
        1. Создаем LIMIT заявку
        2. Через некоторое время отменяем её
        """
        order = self.generator.generate_order(
            symbol=symbol,
            side="BUY",
            order_type="LIMIT",
            price=random.uniform(100, 200),
            quantity=random.uniform(1, 50),
        )

        cancel_message = {
            "order_id": order["order_id"],
            "user_id": order["user_id"],
            "symbol": order["symbol"],
            "side": order["side"],
            "reason": "User cancelled",
            "timestamp": datetime.utcnow().isoformat(),
        }

        return {"order": order, "cancel": cancel_message}

    # ==================== СЦЕНАРИЙ 9: MULTIPLE ORDERS (Стресс) ====================

    def scenario_multiple_orders(
        self, symbol: str = "AAPL", count: int = 10
    ) -> List[Dict]:
        """
        Сценарий 9: Множественные заявки (стресс-тест).
        Создает N случайных заявок.
        """
        orders = []
        for _ in range(count):
            side = random.choice(["BUY", "SELL"])
            order_type = random.choice(
                ["LIMIT", "LIMIT", "LIMIT", "MARKET"]
            )  # 75% LIMIT

            if order_type == "MARKET":
                price = 0.0
            else:
                price = round(random.uniform(100, 500), 2)

            order = self.generator.generate_order(
                symbol=symbol,
                side=side,
                order_type=order_type,
                price=price,
                quantity=round(random.uniform(0.1, 100), 2),
            )
            orders.append(order)

        return orders

    # ==================== СЦЕНАРИЙ 10: INVALID ORDER ====================

    def scenario_invalid_order(self, symbol: str = "AAPL") -> List[Dict]:
        """
        Сценарий 10: Некорректная заявка (LIMIT без цены).
        → Должна быть отклонена.
        """
        order = {
            "order_id": f"invalid-order-{uuid.uuid4().hex[:8]}",
            "user_id": f"user-invalid",
            "symbol": symbol,
            "side": "BUY",
            "order_type": "LIMIT",
            "price": None,  # Некорректно для LIMIT
            "quantity": 10.0,
            "status": "PENDING",
            "timestamp": datetime.utcnow().isoformat(),
        }
        return [order]


# ==================== ОСНОВНОЙ КЛАСС ДЛЯ ОТПРАВКИ ====================


class KafkaTestSender:
    """Отправляет тестовые сообщения в Kafka."""

    def __init__(self, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS):
        self.bootstrap_servers = bootstrap_servers
        self.producer: Optional[AIOKafkaProducer] = None
        self.scenario_generator = ScenarioGenerator()

    async def start(self):
        """Запускает Kafka Producer."""
        self.producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        )
        await self.producer.start()
        print(f"✅ Kafka Producer started. Connected to {self.bootstrap_servers}")

    async def stop(self):
        """Останавливает Kafka Producer."""
        if self.producer:
            await self.producer.stop()
            print("✅ Kafka Producer stopped")

    async def send_order(self, order: Dict[str, Any], topic: str = ORDER_CREATED_TOPIC):
        """
        Отправляет одну заявку в Kafka.
        """
        key = order.get("symbol", "unknown").encode("utf-8")
        await self.producer.send(topic, value=order, key=key)

        price_str = f"{order['price']:.2f}" if order.get("price") else "MARKET"
        print(
            f"  📤 Sent: {order['order_id'][:12]}... | {order['side']} {order['order_type']} "
            f"{order['quantity']} @ {price_str} → {topic}"
        )

    async def send_orders(self, orders: List[Dict[str, Any]], delay: float = 0.1):
        """
        Отправляет список заявок в Kafka с задержкой между ними.
        """
        for i, order in enumerate(orders):
            await self.send_order(order)
            if i < len(orders) - 1:
                await asyncio.sleep(delay)

    async def send_scenario(
        self,
        scenario_name: str,
        symbol: str = "AAPL",
        count: int = 10,
        delay: float = 0.1,
    ):
        """
        Запускает конкретный сценарий.
        """
        print(f"\n{'=' * 60}")
        print(f"📋 SCENARIO: {scenario_name}")
        print(f"{'=' * 60}")

        scenario_method = getattr(self.scenario_generator, scenario_name, None)
        if not scenario_method:
            print(f"❌ Scenario '{scenario_name}' not found")
            return

        # Выполняем сценарий
        result = (
            scenario_method(symbol=symbol)
            if count <= 10
            else scenario_method(symbol=symbol, count=count)
        )

        # Отправляем результаты
        if isinstance(result, dict):
            # Сценарий с отменой заявки
            if "order" in result and "cancel" in result:
                await self.send_order(result["order"])
                await asyncio.sleep(0.5)  # Ждем, чтобы OBS обработал
                # Отправляем отмену
                await self.send_order(result["cancel"], topic=ORDER_CANCELLED_TOPIC)
        else:
            # Список заявок
            await self.send_orders(result, delay=delay)

        print(f"✅ Scenario '{scenario_name}' completed")


# ==================== ПОЛНЫЙ ТЕСТОВЫЙ СЦЕНАРИЙ ====================


async def run_test_suite(
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS, symbol: str = "AAPL"
):
    """
    Запускает полный набор тестовых сценариев.
    """
    sender = KafkaTestSender(bootstrap_servers)

    try:
        await sender.start()

        print("\n" + "=" * 60)
        print("🚀 STARTING ORDER BOOK TEST SUITE")
        print("=" * 60)

        # Сценарий 1: LIMIT BUY без матчинга
        await sender.send_scenario("scenario_limit_buy_no_match", symbol)
        await asyncio.sleep(1)

        # Сценарий 2: LIMIT SELL без матчинга
        await sender.send_scenario("scenario_limit_sell_no_match", symbol)
        await asyncio.sleep(1)

        # Сценарий 3: Полный матчинг BUY
        await sender.send_scenario("scenario_full_match_buy", symbol)
        await asyncio.sleep(1)

        # Сценарий 4: Полный матчинг SELL
        await sender.send_scenario("scenario_full_match_sell", symbol)
        await asyncio.sleep(1)

        # Сценарий 5: Частичный матчинг
        await sender.send_scenario("scenario_partial_match", symbol)
        await asyncio.sleep(1)

        # Сценарий 6: MARKET BUY
        await sender.send_scenario("scenario_market_buy", symbol)
        await asyncio.sleep(1)

        # Сценарий 7: MARKET SELL
        await sender.send_scenario("scenario_market_sell", symbol)
        await asyncio.sleep(1)

        # Сценарий 8: Отмена заявки
        await sender.send_scenario("scenario_cancel_order", symbol)
        await asyncio.sleep(1)

        # Сценарий 9: Множественные заявки (стресс)
        await sender.send_scenario(
            "scenario_multiple_orders", symbol, count=10, delay=0.05
        )
        await asyncio.sleep(1)

        # Сценарий 10: Некорректная заявка
        await sender.send_scenario("scenario_invalid_order", symbol)
        await asyncio.sleep(1)

        print("\n" + "=" * 60)
        print("✅ ALL SCENARIOS COMPLETED!")
        print("=" * 60)
        print("\n📊 Check Order Book Service logs for results.")
        print("🔍 Check Redis for order book state.")

    except Exception as e:
        print(f"❌ Error: {e}")
    finally:
        await sender.stop()


# ==================== КОМАНДНАЯ СТРОКА ====================


async def main():
    """
    Основная функция с парсингом аргументов командной строки.
    """
    parser = argparse.ArgumentParser(
        description="Generate test messages for Order Book Service"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Kafka bootstrap servers (default: localhost:9092)",
    )
    parser.add_argument(
        "--symbol", default="AAPL", help="Trading symbol (default: AAPL)"
    )
    parser.add_argument(
        "--scenario",
        choices=[
            "scenario_limit_buy_no_match",
            "scenario_limit_sell_no_match",
            "scenario_full_match_buy",
            "scenario_full_match_sell",
            "scenario_partial_match",
            "scenario_market_buy",
            "scenario_market_sell",
            "scenario_cancel_order",
            "scenario_multiple_orders",
            "scenario_invalid_order",
        ],
        help="Run specific scenario only",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=10,
        help="Number of orders for scenario_multiple_orders (default: 10)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.1,
        help="Delay between messages in seconds (default: 0.1)",
    )
    parser.add_argument("--all", action="store_true", help="Run all scenarios")

    args = parser.parse_args()

    if args.scenario:
        # Запускаем один сценарий
        sender = KafkaTestSender(args.bootstrap_servers)
        try:
            await sender.start()

            scenario_method = getattr(sender.scenario_generator, args.scenario)
            result = (
                scenario_method(symbol=args.symbol)
                if args.scenario != "scenario_multiple_orders"
                else scenario_method(symbol=args.symbol, count=args.count)
            )

            if isinstance(result, dict):
                if "order" in result and "cancel" in result:
                    await sender.send_order(result["order"])
                    await asyncio.sleep(0.5)
                    await sender.send_order(
                        result["cancel"], topic=ORDER_CANCELLED_TOPIC
                    )
            else:
                await sender.send_orders(result, delay=args.delay)

            print(f"\n✅ Scenario '{args.scenario}' completed")
        except Exception as e:
            print(f"❌ Error: {e}")
        finally:
            await sender.stop()
    else:
        # Запускаем все сценарии
        await run_test_suite(args.bootstrap_servers, args.symbol)


if __name__ == "__main__":
    asyncio.run(main())
