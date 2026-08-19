"""
Полный тестовый сценарий для проверки Execution Service.

Сценарий:
1. Создает аккаунты в Account Service (покупатель и продавец)
2. Создает заявки в Order Management Service (BUY и SELL)
3. Публикует событие trade.executed в Kafka

Execution Service должен:
- Получить trade.executed
- Обновить статусы заявок в OMS
- Финализировать сделку в Account Service
- Опубликовать trade.finalized
"""

from __future__ import annotations

import argparse
import asyncio
import json
import uuid
from datetime import datetime
from typing import Any

import grpc
from aiokafka import AIOKafkaProducer

# Импортируем сгенерированные gRPC файлы
try:
    from app.providers.account_grpc import account_pb2, account_pb2_grpc
    from app.providers.oms_grpc import oms_pb2, oms_pb2_grpc
except ImportError:
    print("❌ Please generate gRPC code first:")
    print(
        "   python -m grpc_tools.protoc -I ./proto --python_out=./generated --grpc_python_out=./generated ./proto/account.proto"
    )
    print(
        "   python -m grpc_tools.protoc -I ./proto --python_out=./generated --grpc_python_out=./generated ./proto/order_service.proto"
    )
    raise


# ==================== КОНФИГУРАЦИЯ ====================

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
ACCOUNT_SERVICE_HOST = "10.104.21.251"
ACCOUNT_SERVICE_PORT = 80
ORDER_SERVICE_HOST = "10.104.21.251"
ORDER_SERVICE_PORT = 80
TRADE_EXECUTED_TOPIC = "trade.executed"


# ==================== GLOBAL CLIENTS ====================


class AccountServiceClient:
    """gRPC клиент для Account Service."""

    def __init__(
        self, host: str = ACCOUNT_SERVICE_HOST, port: int = ACCOUNT_SERVICE_PORT
    ):
        self.channel = grpc.aio.insecure_channel(f"{host}:{port}")
        self.stub = account_pb2_grpc.AccountServiceStub(self.channel)

    async def deposit(
        self,
        user_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        description: str = "Test deposit",
    ) -> dict[str, Any]:
        """Пополняет баланс пользователя."""
        try:
            request = account_pb2.DepositRequest(
                user_id=user_id,
                amount=amount,
                currency=currency,
                idempotency_key=idempotency_key,
                description=description,
            )

            response = await self.stub.Deposit(request, timeout=5.0)

            return {
                "success": response.success,
                "message": response.message,
                "new_balance": response.new_balance,
                "transaction_id": response.transaction_id,
            }

        except grpc.aio.AioRpcError as e:
            print(f"❌ gRPC Error: {e.code()} - {e.details()}")
            return {
                "success": False,
                "message": e.details(),
                "new_balance": 0,
                "transaction_id": "",
            }

    async def get_balance(self, user_id: str, currency: str) -> dict[str, Any]:
        """Получает баланс пользователя."""
        try:
            request = account_pb2.BalanceRequest(user_id=user_id, currency=currency)

            response = await self.stub.GetBalance(request, timeout=5.0)

            balances = []
            for item in response.balances:
                balances.append(
                    {
                        "currency": item.currency,
                        "available": item.available,
                        "frozen": item.frozen,
                        "total": item.total,
                    }
                )

            return {"user_id": response.user_id, "balances": balances}

        except grpc.aio.AioRpcError as e:
            print(f"❌ gRPC Error: {e.code()} - {e.details()}")
            return {"user_id": user_id, "balances": []}


class OrderServiceClient:
    """gRPC клиент для Order Management Service."""

    def __init__(self, host: str = ORDER_SERVICE_HOST, port: int = ORDER_SERVICE_PORT):
        self.channel = grpc.aio.insecure_channel(f"{host}:{port}")
        self.stub = oms_pb2_grpc.OrderServiceStub(self.channel)

    async def create_order(
        self,
        user_id: str,
        symbol: str,
        side: str,
        order_type: str,
        idempotency_key: str,
        price: float | None = None,
        quantity: float = 1.0,
    ) -> dict[str, Any]:
        """Создает заявку."""
        try:
            request = oms_pb2.CreateOrderRequest(
                user_id=user_id,
                symbol=symbol,
                side=side,
                order_type=order_type,
                quantity=quantity,
                idempotency_key=idempotency_key,
            )

            if price is not None:
                request.price = price

            metadata = [("authorization", "Bearer test-token")]

            response = await self.stub.CreateOrder(
                request, metadata=metadata, timeout=5.0
            )

            return {
                "success": True,
                "order_id": response.order_id,
                "user_id": response.user_id,
                "symbol": response.symbol,
                "side": response.side,
                "order_type": response.order_type,
                "price": response.price,
                "quantity": response.quantity,
                "filled_quantity": response.filled_quantity,
                "status": response.status,
            }

        except grpc.aio.AioRpcError as e:
            print(f"❌ gRPC Error: {e.code()} - {e.details()}")
            return {"success": False, "error": e.details()}


# ==================== TEST CLASS ====================


class ExecutionTestFlow:
    """Полный тестовый сценарий для Execution Service."""

    def __init__(self):
        self.account_client = AccountServiceClient()
        self.order_client = OrderServiceClient()
        self.kafka_producer: AIOKafkaProducer | None = None

        # Тестовые данные
        self.buyer_id = f"{uuid.uuid4()}"
        self.seller_id = f"{uuid.uuid4()}"
        self.symbol = "AAPL"
        self.price = 150.50
        self.quantity = 10.0
        self.buy_order_id = None
        self.sell_order_id = None
        self.trade_id = None

    async def start_kafka(self):
        """Запускает Kafka Producer."""
        self.kafka_producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        )
        await self.kafka_producer.start()
        print("✅ Kafka Producer started")

    async def stop_kafka(self):
        """Останавливает Kafka Producer."""
        if self.kafka_producer:
            await self.kafka_producer.stop()
            print("✅ Kafka Producer stopped")

    # ==================== ШАГ 1: СОЗДАНИЕ АККАУНТОВ ====================

    async def setup_accounts(self):
        """Создает аккаунты для покупателя и продавца."""
        print("\n" + "=" * 60)
        print("STEP 1: Creating accounts in Account Service")
        print("=" * 60)

        # Покупатель: пополняем USD
        print(f"\n📝 Creating buyer account: {self.buyer_id}")
        amount = self.price * self.quantity * 100  # +100 комиссия
        result = await self.account_client.deposit(
            user_id=self.buyer_id,
            amount=amount,
            currency="USD",
            idempotency_key=f"deposit-buyer-{uuid.uuid4()}",
            description=f"Test deposit for buyer (${amount})",
        )

        if result["success"]:
            print(f"   ✅ Buyer USD balance: ${result['new_balance']:.2f}")
        else:
            print(f"   ❌ Failed to deposit buyer: {result['message']}")
            return False

        # Продавец: пополняем акции
        print(f"\n📝 Creating seller account: {self.seller_id}")
        result = await self.account_client.deposit(
            user_id=self.seller_id,
            amount=self.quantity,
            currency=self.symbol,
            idempotency_key=f"deposit-seller-{uuid.uuid4()}",
            description=f"Test deposit for seller ({self.quantity} {self.symbol})",
        )

        if result["success"]:
            print(f"   ✅ Seller {self.symbol} balance: {result['new_balance']:.4f}")
        else:
            print(f"   ❌ Failed to deposit seller: {result['message']}")
            return False

        # Проверяем балансы
        print("\n📊 Checking balances:")

        buyer_balance = await self.account_client.get_balance(self.buyer_id, "USD")
        if buyer_balance["balances"]:
            print(f"   Buyer USD: ${buyer_balance['balances'][0]['available']:.2f}")

        seller_balance = await self.account_client.get_balance(
            self.seller_id, self.symbol
        )
        if seller_balance["balances"]:
            print(
                f"   Seller {self.symbol}: {seller_balance['balances'][0]['available']:.4f}"
            )

        return True

    # ==================== ШАГ 2: СОЗДАНИЕ ЗАЯВОК ====================

    async def create_orders(self):
        """Создает заявки на покупку и продажу."""
        print("\n" + "=" * 60)
        print("STEP 2: Creating orders in Order Management Service")
        print("=" * 60)

        # 1. Создаем SELL заявку (продавец)
        print(f"\n📝 Creating SELL order for {self.seller_id}")
        sell_idempotency = f"{uuid.uuid4()}"

        result = await self.order_client.create_order(
            user_id=self.seller_id,
            symbol=self.symbol,
            side="SELL",
            order_type="LIMIT",
            idempotency_key=sell_idempotency,
            price=self.price,
            quantity=self.quantity,
        )

        if not result["success"]:
            print(
                f"   ❌ Failed to create SELL order: {result.get('error', 'Unknown error')}"
            )
            return False

        self.sell_order_id = result["order_id"]
        print(f"   ✅ SELL order created: {self.sell_order_id}")
        print(
            f"      Symbol: {result['symbol']}, Price: ${result['price']}, Qty: {result['quantity']}"
        )

        # 2. Создаем BUY заявку (покупатель)
        print(f"\n📝 Creating BUY order for {self.buyer_id}")
        buy_idempotency = f"{uuid.uuid4()}"

        result = await self.order_client.create_order(
            user_id=self.buyer_id,
            symbol=self.symbol,
            side="BUY",
            order_type="LIMIT",
            idempotency_key=buy_idempotency,
            price=self.price,
            quantity=self.quantity,
        )

        if not result["success"]:
            print(
                f"   ❌ Failed to create BUY order: {result.get('error', 'Unknown error')}"
            )
            return False

        self.buy_order_id = result["order_id"]
        print(f"   ✅ BUY order created: {self.buy_order_id}")
        print(
            f"      Symbol: {result['symbol']}, Price: ${result['price']}, Qty: {result['quantity']}"
        )

        return True

    # ==================== ШАГ 3: ПУБЛИКАЦИЯ TRADE.EXECUTED ====================

    async def publish_trade_executed(self):
        """Публикует событие trade.executed в Kafka."""
        print("\n" + "=" * 60)
        print("STEP 3: Publishing trade.executed to Kafka")
        print("=" * 60)

        self.trade_id = f"{uuid.uuid4()}"

        trade_event = {
            "trade_id": self.trade_id,
            "buy_order_id": self.buy_order_id,
            "sell_order_id": self.sell_order_id,
            "buyer_id": self.buyer_id,
            "seller_id": self.seller_id,
            "symbol": self.symbol,
            "price": self.price,
            "quantity": self.quantity,
            "buy_filled_quantity": self.quantity,
            "sell_filled_quantity": self.quantity,
            "buy_remaining": 0.0,
            "sell_remaining": 0.0,
            "buy_order_status": "FILLED",
            "sell_order_status": "FILLED",
            "buy_original_quantity": self.quantity,
            "sell_original_quantity": self.quantity,
            "timestamp": datetime.utcnow().isoformat(),
        }

        print(f"\n📤 Publishing trade event:")
        print(f"   Trade ID: {self.trade_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Price: ${self.price:.2f}")
        print(f"   Quantity: {self.quantity}")
        print(f"   Buyer: {self.buyer_id}")
        print(f"   Seller: {self.seller_id}")
        print(f"   Buy Order: {self.buy_order_id}")
        print(f"   Sell Order: {self.sell_order_id}")

        await self.kafka_producer.send(
            TRADE_EXECUTED_TOPIC, value=trade_event, key=self.symbol.encode("utf-8")
        )

        print("\n✅ trade.executed published to Kafka")
        print(f"   Topic: {TRADE_EXECUTED_TOPIC}")
        print(f"   Key: {self.symbol}")

        return True

    # ==================== ШАГ 4: ПРОВЕРКА РЕЗУЛЬТАТОВ ====================

    async def verify_results(self):
        """Проверяет результаты после обработки Execution Service."""
        print("\n" + "=" * 60)
        print("STEP 4: Verifying results")
        print("=" * 60)

        # Ждем обработки Execution Service
        print("\n⏳ Waiting for Execution Service to process...")
        await asyncio.sleep(10)

        # 1. Проверяем статусы заявок в OMS
        print("\n📊 Checking order statuses in OMS:")

        # Получаем BUY заявку (используем gRPC GetOrder)
        try:
            request = oms_pb2.GetOrderRequest(
                user_id=self.buyer_id, order_id=self.buy_order_id
            )
            metadata = [("authorization", "Bearer test-token")]
            response = await self.order_client.stub.GetOrder(
                request, metadata=metadata, timeout=5.0
            )

            print(f"   BUY order status: {response.status}")
            print(f"   Filled quantity: {response.filled_quantity}/{response.quantity}")
        except Exception as e:
            print(f"   ❌ Failed to get BUY order: {e}")

        # Получаем SELL заявку
        try:
            request = oms_pb2.GetOrderRequest(
                user_id=self.seller_id, order_id=self.sell_order_id
            )
            metadata = [("authorization", "Bearer test-token")]
            response = await self.order_client.stub.GetOrder(
                request, metadata=metadata, timeout=5.0
            )

            print(f"   SELL order status: {response.status}")
            print(f"   Filled quantity: {response.filled_quantity}/{response.quantity}")
        except Exception as e:
            print(f"   ❌ Failed to get SELL order: {e}")

        # 2. Проверяем балансы в Account Service
        print("\n💰 Checking balances in Account Service:")

        # Покупатель: USD уменьшился, акции увеличились
        buyer_usd = await self.account_client.get_balance(self.buyer_id, "USD")
        buyer_asset = await self.account_client.get_balance(self.buyer_id, self.symbol)

        if buyer_usd["balances"]:
            print(f"   Buyer USD: ${buyer_usd['balances'][0]['available']:.2f}")
        if buyer_asset["balances"]:
            print(
                f"   Buyer {self.symbol}: {buyer_asset['balances'][0]['available']:.4f}"
            )

        # Продавец: USD увеличился, акции уменьшились
        seller_usd = await self.account_client.get_balance(self.seller_id, "USD")
        seller_asset = await self.account_client.get_balance(
            self.seller_id, self.symbol
        )

        if seller_usd["balances"]:
            print(f"   Seller USD: ${seller_usd['balances'][0]['available']:.2f}")
        if seller_asset["balances"]:
            print(
                f"   Seller {self.symbol}: {seller_asset['balances'][0]['available']:.4f}"
            )

    # ==================== RUN ====================

    async def run(self):
        """Запускает полный тестовый сценарий."""
        print("\n" + "=" * 60)
        print("🚀 EXECUTION SERVICE FULL TEST FLOW")
        print("=" * 60)

        try:
            # 1. Запускаем Kafka
            # await self.start_kafka()

            # 2. Создаем аккаунты
            if not await self.setup_accounts():
                print("\n❌ Failed to setup accounts")
                return False

            # 3. Создаем заявки
            if not await self.create_orders():
                print("\n❌ Failed to create orders")
                return False

            # # 4. Публикуем trade.executed
            # if not await self.publish_trade_executed():
            #     print("\n❌ Failed to publish trade.executed")
            #     return False

            # 5. Проверяем результаты
            await self.verify_results()

            print("\n" + "=" * 60)
            print("✅ TEST COMPLETED")
            print("=" * 60)
            print("\n📝 Summary:")
            print(f"   Trade ID: {self.trade_id}")
            print(f"   Buyer: {self.buyer_id}")
            print(f"   Seller: {self.seller_id}")
            print(f"   Symbol: {self.symbol}")
            print(f"   Price: ${self.price:.2f}")
            print(f"   Quantity: {self.quantity}")
            print(f"   Buy Order: {self.buy_order_id}")
            print(f"   Sell Order: {self.sell_order_id}")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False

        finally:
            await self.stop_kafka()


# ==================== COMMAND LINE ====================


async def main():
    """Основная функция с парсингом аргументов."""
    parser = argparse.ArgumentParser(description="Full test flow for Execution Service")
    parser.add_argument(
        "--kafka",
        default="localhost:9092",
        help="Kafka bootstrap servers (default: localhost:9092)",
    )
    parser.add_argument(
        "--account-host",
        default="localhost",
        help="Account Service host (default: localhost)",
    )
    parser.add_argument(
        "--account-port",
        type=int,
        default=50051,
        help="Account Service port (default: 50051)",
    )
    parser.add_argument(
        "--order-host",
        default="localhost",
        help="Order Management Service host (default: localhost)",
    )
    parser.add_argument(
        "--order-port",
        type=int,
        default=50051,
        help="Order Management Service port (default: 50051)",
    )
    parser.add_argument(
        "--symbol", default="AAPL", help="Trading symbol (default: AAPL)"
    )
    parser.add_argument(
        "--price",
        type=float,
        default=150.50,
        help="Price for LIMIT orders (default: 150.50)",
    )
    parser.add_argument(
        "--quantity", type=float, default=10.0, help="Quantity (default: 10.0)"
    )

    args = parser.parse_args()

    # Обновляем глобальные настройки
    global \
        ACCOUNT_SERVICE_HOST, \
        ACCOUNT_SERVICE_PORT, \
        ORDER_SERVICE_HOST, \
        ORDER_SERVICE_PORT
    ACCOUNT_SERVICE_HOST = args.account_host
    ACCOUNT_SERVICE_PORT = args.account_port
    ORDER_SERVICE_HOST = args.order_host
    ORDER_SERVICE_PORT = args.order_port

    # Запускаем тест
    test = ExecutionTestFlow()
    test.symbol = args.symbol
    test.price = args.price
    test.quantity = args.quantity

    await test.run()


if __name__ == "__main__":
    asyncio.run(main())
