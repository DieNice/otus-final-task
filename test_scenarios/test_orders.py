# test_full_scenario_with_orders.py
"""
Расширенный тестовый сценарий:
1. Регистрация пользователя
2. Логин пользователя
3. Пополнение баланса на случайную сумму от 10000 до 50000
4. Различные сценарии создания и отмены заказов
"""

from __future__ import annotations

import asyncio
import random
import uuid
from datetime import datetime
from typing import Any

import grpc
import httpx

# Импортируем сгенерированные gRPC файлы
try:
    from account_grpc import account_pb2, account_pb2_grpc
    from oms_grpc import oms_pb2, oms_pb2_grpc
except ImportError:
    print("❌ Please generate gRPC code first:")
    print(
        "   python -m grpc_tools.protoc -I ./proto --python_out=./generated --grpc_python_out=./generated ./proto/account.proto"
    )
    print(
        "   python -m grpc_tools.protoc -I ./proto --python_out=./generated --grpc_python_out=./generated ./proto/oms.proto"
    )
    raise


# ==================== КОНФИГУРАЦИЯ ====================

AUTH_SERVICE_URL = "http://10.104.21.251"
ACCOUNT_SERVICE_HOST = "10.104.21.251"
ACCOUNT_SERVICE_PORT = 80
ORDER_SERVICE_HOST = "10.104.21.251"
ORDER_SERVICE_PORT = 80


# ==================== HTTP CLIENT ====================


class AuthServiceClient:
    """HTTP клиент для Auth Service с использованием httpx."""

    def __init__(self, base_url: str = AUTH_SERVICE_URL):
        self.base_url = base_url
        self.client: httpx.AsyncClient | None = None
        self.access_token: str | None = None

    async def __aenter__(self):
        self.client = httpx.AsyncClient(timeout=30.0)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            await self.client.aclose()

    async def register(
        self,
        username: str,
        email: str,
        password: str,
        first_name: str,
        last_name: str,
        phone: str,
    ) -> dict[str, Any]:
        """Регистрирует нового пользователя."""
        url = f"{self.base_url}/auth/register"
        data = {
            "username": username,
            "email": email,
            "password": password,
            "first_name": first_name,
            "last_name": last_name,
            "phone": phone,
        }

        try:
            response = await self.client.post(url, json=data)

            if response.status_code == 200:
                result = response.json()
                print(f"   ✅ User registered: {result.get('username')}")
                return {"success": True, "data": result}
            else:
                error = response.text
                print(f"   ❌ Registration failed: {error}")
                return {
                    "success": False,
                    "error": error,
                    "status": response.status_code,
                }

        except httpx.TimeoutException:
            print("   ❌ Registration timeout")
            return {"success": False, "error": "Request timeout"}
        except httpx.HTTPError as e:
            print(f"   ❌ HTTP error: {e}")
            return {"success": False, "error": str(e)}

    async def login(self, username: str, password: str) -> dict[str, Any]:
        """
        Авторизует пользователя.
        Использует application/x-www-form-urlencoded как требует FastAPI.
        """
        url = f"{self.base_url}/auth/login"

        data = {
            "username": username,
            "password": password,
        }

        try:
            response = await self.client.post(
                url,
                data=data,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )

            if response.status_code == 200:
                result = response.json()
                self.access_token = result.get("access_token")
                print(f"   ✅ User logged in: {username}")
                return {"success": True, "data": result}
            else:
                error = response.text
                print(f"   ❌ Login failed: {error}")
                return {
                    "success": False,
                    "error": error,
                    "status": response.status_code,
                }

        except httpx.TimeoutException:
            print("   ❌ Login timeout")
            return {"success": False, "error": "Request timeout"}
        except httpx.HTTPError as e:
            print(f"   ❌ HTTP error: {e}")
            return {"success": False, "error": str(e)}


# ==================== GRPC CLIENTS ====================


class AccountServiceClient:
    """gRPC клиент для Account Service."""

    def __init__(
        self, host: str = ACCOUNT_SERVICE_HOST, port: int = ACCOUNT_SERVICE_PORT
    ):
        self.host = host
        self.port = port
        self.channel: grpc.aio.Channel | None = None
        self.stub: account_pb2_grpc.AccountServiceStub | None = None
        self.access_token: str | None = None

    async def connect(self, access_token: str | None = None):
        """Устанавливает соединение с gRPC сервером."""
        self.access_token = access_token
        self.channel = grpc.aio.insecure_channel(f"{self.host}:{self.port}")
        self.stub = account_pb2_grpc.AccountServiceStub(self.channel)

    async def close(self):
        """Закрывает gRPC канал."""
        if self.channel:
            await self.channel.close()

    def _get_metadata(self) -> list[tuple[str, str]]:
        """Возвращает метаданные для gRPC запроса с access_token."""
        metadata = []
        if self.access_token:
            metadata.append(("authorization", f"Bearer {self.access_token}"))
        return metadata

    async def deposit(
        self,
        user_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        description: str = "Test deposit",
    ) -> dict[str, Any]:
        """Пополняет баланс пользователя."""
        if not self.stub:
            await self.connect()

        try:
            request = account_pb2.DepositRequest(
                user_id=user_id,
                amount=amount,
                currency=currency,
                idempotency_key=idempotency_key,
                description=description,
            )

            response = await self.stub.Deposit(
                request, metadata=self._get_metadata(), timeout=5.0
            )

            return {
                "success": response.success,
                "message": response.message,
                "new_balance": response.new_balance,
                "transaction_id": response.transaction_id,
            }

        except grpc.aio.AioRpcError as e:
            print(f"   ❌ gRPC Error: {e.code()} - {e.details()}")
            return {
                "success": False,
                "message": e.details(),
                "new_balance": 0,
                "transaction_id": "",
            }

    async def get_balance(
        self, user_id: str, currency: str | None = None
    ) -> dict[str, Any]:
        """Получает баланс пользователя."""
        if not self.stub:
            await self.connect()

        try:
            request = account_pb2.BalanceRequest(user_id=user_id)
            if currency:
                request.currency = currency

            response = await self.stub.GetBalance(
                request, metadata=self._get_metadata(), timeout=5.0
            )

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
            print(f"   ❌ gRPC Error: {e.code()} - {e.details()}")
            return {"user_id": user_id, "balances": []}


class OrderServiceClient:
    """gRPC клиент для Order Management Service."""

    def __init__(self, host: str = ORDER_SERVICE_HOST, port: int = ORDER_SERVICE_PORT):
        self.host = host
        self.port = port
        self.channel: grpc.aio.Channel | None = None
        self.stub: oms_pb2_grpc.OrderServiceStub | None = None
        self.access_token: str | None = None

    async def connect(self, access_token: str | None = None):
        """Устанавливает соединение с gRPC сервером."""
        self.access_token = access_token
        self.channel = grpc.aio.insecure_channel(f"{self.host}:{self.port}")
        self.stub = oms_pb2_grpc.OrderServiceStub(self.channel)

    async def close(self):
        """Закрывает gRPC канал."""
        if self.channel:
            await self.channel.close()

    def _get_metadata(self) -> list[tuple[str, str]]:
        """Возвращает метаданные для gRPC запроса с access_token."""
        metadata = []
        if self.access_token:
            metadata.append(("authorization", f"Bearer {self.access_token}"))
        return metadata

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
        if not self.stub:
            await self.connect()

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

            response = await self.stub.CreateOrder(
                request, metadata=self._get_metadata(), timeout=5.0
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
            print(f"   ❌ gRPC Error: {e.code()} - {e.details()}")
            return {"success": False, "error": e.details(), "code": e.code()}

    async def cancel_order(
        self,
        user_id: str,
        order_id: str,
    ) -> dict[str, Any]:
        """Отменяет заявку."""
        if not self.stub:
            await self.connect()

        try:
            request = oms_pb2.CancelOrderRequest(
                user_id=user_id,
                order_id=order_id,
            )

            response = await self.stub.CancelOrder(
                request, metadata=self._get_metadata(), timeout=5.0
            )

            return {
                "success": True,
                "order_id": response.order_id,
                "status": response.status,
                "message": response.message,
            }

        except grpc.aio.AioRpcError as e:
            print(f"   ❌ gRPC Error: {e.code()} - {e.details()}")
            return {"success": False, "error": e.details(), "code": e.code()}

    async def get_order(
        self,
        user_id: str,
        order_id: str,
    ) -> dict[str, Any]:
        """Получает информацию о заявке."""
        if not self.stub:
            await self.connect()

        try:
            request = oms_pb2.GetOrderRequest(
                user_id=user_id,
                order_id=order_id,
            )

            response = await self.stub.GetOrder(
                request, metadata=self._get_metadata(), timeout=5.0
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
            print(f"   ❌ gRPC Error: {e.code()} - {e.details()}")
            return {"success": False, "error": e.details(), "code": e.code()}


# ==================== БАЗОВЫЙ ТЕСТОВЫЙ СЦЕНАРИЙ ====================


class BaseTestScenario:
    """Базовый тестовый сценарий с регистрацией, логином и депозитом."""

    def __init__(self):
        self.auth_client: AuthServiceClient | None = None
        self.account_client: AccountServiceClient | None = None
        self.order_client: OrderServiceClient | None = None

        # Тестовые данные
        self.test_user = {
            "username": f"test_user_{uuid.uuid4().hex[:8]}",
            "email": f"test_{uuid.uuid4().hex[:8]}@example.com",
            "password": "TestPassword123!",
            "first_name": "Test",
            "last_name": "User",
            "phone": f"+1234567890{uuid.uuid4().hex[:4]}",
        }
        self.user_id: str | None = None
        self.access_token: str | None = None
        self.deposit_amount: float = 0.0
        self.shares_amount: float = 0.0

        # Параметры заказа
        self.symbol: str = "AAPL"
        self.order_price: float = 0.0
        self.order_quantity: float = 0.0
        self.order_id: str | None = None

    async def __aenter__(self):
        self.auth_client = await AuthServiceClient().__aenter__()
        self.account_client = AccountServiceClient()
        self.order_client = OrderServiceClient()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.auth_client:
            await self.auth_client.__aexit__(exc_type, exc_val, exc_tb)
        if self.account_client:
            await self.account_client.close()
        if self.order_client:
            await self.order_client.close()

    async def register_user(self) -> bool:
        """Регистрирует нового пользователя."""
        print("\n" + "=" * 60)
        print("STEP 1: Register new user")
        print("=" * 60)

        print(f"\n📝 Registering user:")
        print(f"   Username: {self.test_user['username']}")
        print(f"   Email: {self.test_user['email']}")

        result = await self.auth_client.register(**self.test_user)

        if not result["success"]:
            print("\n❌ Registration failed")
            return False

        user_data = result["data"]
        self.user_id = str(user_data.get("user_id"))
        print(f"\n   ✅ User ID: {self.user_id}")

        return True

    async def login_user(self) -> bool:
        """Авторизует пользователя."""
        print("\n" + "=" * 60)
        print("STEP 2: Login user")
        print("=" * 60)

        print(f"\n🔑 Logging in as: {self.test_user['username']}")

        result = await self.auth_client.login(
            username=self.test_user["username"],
            password=self.test_user["password"],
        )

        if not result["success"]:
            print("\n❌ Login failed")
            return False

        self.access_token = result["data"].get("access_token")
        print(f"   ✅ Access token: {self.access_token[:30]}...")

        # Подключаем gRPC клиенты с access_token
        await self.account_client.connect(self.access_token)
        await self.order_client.connect(self.access_token)

        return True

    async def deposit_balance(self) -> bool:
        """Пополняет баланс USD на случайную сумму от 10000 до 50000."""
        print("\n" + "=" * 60)
        print("STEP 3: Deposit USD balance")
        print("=" * 60)

        self.deposit_amount = round(random.uniform(10000, 50000), 2)
        currency = "USD"
        idempotency_key = str(uuid.uuid4())
        description = f"Test deposit {datetime.now().isoformat()}"

        print(f"\n💰 Depositing USD:")
        print(f"   User ID: {self.user_id}")
        print(f"   Amount: ${self.deposit_amount:,.2f}")
        print(f"   Currency: {currency}")

        result = await self.account_client.deposit(
            user_id=self.user_id,
            amount=self.deposit_amount,
            currency=currency,
            idempotency_key=idempotency_key,
            description=description,
        )

        if not result["success"]:
            print(f"\n❌ Deposit failed: {result.get('message')}")
            return False

        print(f"\n   ✅ Deposit successful!")
        print(f"      Transaction ID: {result['transaction_id']}")
        print(f"      New balance: ${result['new_balance']:,.2f}")

        return True

    async def deposit_shares(self) -> bool:
        """Пополняет акции на случайную сумму."""
        print("\n" + "=" * 60)
        print("STEP: Deposit shares")
        print("=" * 60)

        self.shares_amount = round(random.uniform(10, 100), 2)
        idempotency_key = str(uuid.uuid4())
        description = f"Deposit {self.shares_amount} {self.symbol} shares"

        print(f"\n📦 Depositing shares:")
        print(f"   User ID: {self.user_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Amount: {self.shares_amount:.2f}")

        result = await self.account_client.deposit(
            user_id=self.user_id,
            amount=self.shares_amount,
            currency=self.symbol,
            idempotency_key=idempotency_key,
            description=description,
        )

        if not result["success"]:
            print(f"\n❌ Failed to deposit shares: {result.get('message')}")
            return False

        print(f"\n   ✅ Shares deposited successfully!")
        print(f"      Transaction ID: {result['transaction_id']}")
        print(f"      New balance: {result['new_balance']:.2f} {self.symbol}")

        return True

    async def verify_balance(self) -> bool:
        """Проверяет баланс пользователя."""
        print("\n📊 Checking balances:")

        # Проверяем USD баланс
        balance = await self.account_client.get_balance(self.user_id, "USD")
        if balance["balances"]:
            for item in balance["balances"]:
                if item["currency"] == "USD":
                    print(
                        f"   USD: Available: ${item['available']:,.2f}, "
                        f"Frozen: ${item['frozen']:,.2f}, Total: ${item['total']:,.2f}"
                    )

        # Проверяем баланс акций
        share_balance = await self.account_client.get_balance(self.user_id, self.symbol)
        if share_balance["balances"]:
            for item in share_balance["balances"]:
                if item["currency"] == self.symbol:
                    print(
                        f"   {self.symbol}: Available: {item['available']:.2f}, "
                        f"Frozen: {item['frozen']:.2f}, Total: {item['total']:.2f}"
                    )

        return True


# ==================== ТЕСТОВЫЕ СЦЕНАРИИ ====================


class TestScenarioBuySuccess(BaseTestScenario):
    """
    Сценарий: Успешная покупка акций.
    1. Регистрация
    2. Логин
    3. Депозит USD (10000-50000)
    4. Создание заказа на покупку (денег достаточно)
    """

    async def create_buy_order(self) -> bool:
        """Создает заказ на покупку."""
        print("\n" + "=" * 60)
        print("STEP 4: Create BUY order (sufficient funds)")
        print("=" * 60)

        # Генерируем случайные параметры заказа
        self.order_quantity = round(random.uniform(1, 10), 2)
        self.order_price = round(random.uniform(50, 200), 2)
        total_cost = self.order_price * self.order_quantity

        print(f"\n📈 Creating BUY order:")
        print(f"   User ID: {self.user_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Side: BUY")
        print(f"   Type: LIMIT")
        print(f"   Price: ${self.order_price:.2f}")
        print(f"   Quantity: {self.order_quantity}")
        print(f"   Total cost: ${total_cost:,.2f}")
        print(f"   Available balance: ${self.deposit_amount:,.2f}")

        if total_cost > self.deposit_amount:
            print(f"\n   ⚠️  Warning: Total cost (${total_cost:,.2f}) exceeds balance!")
            return False

        idempotency_key = str(uuid.uuid4())

        result = await self.order_client.create_order(
            user_id=self.user_id,
            symbol=self.symbol,
            side="BUY",
            order_type="LIMIT",
            idempotency_key=idempotency_key,
            price=self.order_price,
            quantity=self.order_quantity,
        )

        if not result["success"]:
            print(f"\n❌ Order creation failed: {result.get('error')}")
            return False

        self.order_id = result["order_id"]
        print(f"\n   ✅ BUY order created successfully!")
        print(f"      Order ID: {self.order_id}")
        print(f"      Status: {result['status']}")

        return True

    async def run(self):
        """Запускает сценарий."""
        print("\n" + "=" * 60)
        print("🚀 TEST SCENARIO: BUY ORDER (SUFFICIENT FUNDS)")
        print("=" * 60)

        try:
            if not await self.register_user():
                return False
            if not await self.login_user():
                return False
            if not await self.deposit_balance():
                return False
            if not await self.create_buy_order():
                return False

            await self.verify_balance()

            print("\n" + "=" * 60)
            print("✅ TEST COMPLETED SUCCESSFULLY!")
            print("=" * 60)
            print(f"\n📝 Summary:")
            print(f"   User: {self.test_user['username']}")
            print(f"   Balance: ${self.deposit_amount:,.2f}")
            print(
                f"   Order: BUY {self.order_quantity} {self.symbol} @ ${self.order_price:.2f}"
            )
            print(f"   Order ID: {self.order_id}")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


class TestScenarioBuyInsufficientFunds(BaseTestScenario):
    """
    Сценарий: Покупка акций с недостаточным балансом (ошибка).
    1. Регистрация
    2. Логин
    3. Депозит USD (10000-50000)
    4. Создание заказа на покупку (денег НЕ хватает) → ожидается ошибка
    """

    async def create_buy_order_insufficient(self) -> bool:
        """Создает заказ на покупку с недостаточным балансом."""
        print("\n" + "=" * 60)
        print("STEP 4: Create BUY order (insufficient funds - should fail)")
        print("=" * 60)

        # Генерируем параметры заказа так, чтобы денег не хватило
        self.order_quantity = round(random.uniform(100, 500), 2)
        self.order_price = round(random.uniform(100, 500), 2)
        total_cost = self.order_price * self.order_quantity

        print(f"\n📈 Attempting BUY order:")
        print(f"   User ID: {self.user_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Side: BUY")
        print(f"   Type: LIMIT")
        print(f"   Price: ${self.order_price:.2f}")
        print(f"   Quantity: {self.order_quantity}")
        print(f"   Total cost: ${total_cost:,.2f}")
        print(f"   Available balance: ${self.deposit_amount:,.2f}")

        if total_cost <= self.deposit_amount:
            print(f"\n   ⚠️  Total cost (${total_cost:,.2f}) does NOT exceed balance!")
            print("   Adjusting quantity to ensure insufficiency...")
            self.order_quantity = (self.deposit_amount / self.order_price) * 1.5
            total_cost = self.order_price * self.order_quantity
            print(f"   New quantity: {self.order_quantity:.2f}")
            print(f"   New total cost: ${total_cost:,.2f}")

        print(
            "\n   💡 Expected: Order creation should FAIL with insufficient funds error"
        )

        idempotency_key = str(uuid.uuid4())

        result = await self.order_client.create_order(
            user_id=self.user_id,
            symbol=self.symbol,
            side="BUY",
            order_type="LIMIT",
            idempotency_key=idempotency_key,
            price=self.order_price,
            quantity=self.order_quantity,
        )

        # Проверяем, что запрос завершился с ошибкой
        if result["success"]:
            print(f"\n   ❌ Unexpected: Order was created successfully!")
            print(f"      Order ID: {result['order_id']}")
            print(f"      Status: {result['status']}")

            # Отменяем заказ для очистки
            print(f"\n   🔄 Cleaning up - cancelling order...")
            cancel_result = await self.order_client.cancel_order(
                user_id=self.user_id,
                order_id=result["order_id"],
            )
            if cancel_result["success"]:
                print(f"      ✅ Order cancelled")
            else:
                print(f"      ❌ Failed to cancel: {cancel_result.get('error')}")

            return False

        print(f"\n   ✅ Expected error occurred!")
        print(f"      Error: {result.get('error')}")
        print(f"      Code: {result.get('code')}")

        return True

    async def run(self):
        """Запускает сценарий."""
        print("\n" + "=" * 60)
        print("🚀 TEST SCENARIO: BUY ORDER (INSUFFICIENT FUNDS - SHOULD FAIL)")
        print("=" * 60)

        try:
            if not await self.register_user():
                return False
            if not await self.login_user():
                return False
            if not await self.deposit_balance():
                return False
            if not await self.create_buy_order_insufficient():
                return False

            await self.verify_balance()

            print("\n" + "=" * 60)
            print("✅ TEST COMPLETED SUCCESSFULLY!")
            print("=" * 60)
            print(f"\n📝 Summary:")
            print(f"   User: {self.test_user['username']}")
            print(f"   Balance: ${self.deposit_amount:,.2f}")
            print(
                f"   Attempted: BUY {self.order_quantity:.2f} {self.symbol} @ ${self.order_price:.2f}"
            )
            print(f"   Result: ❌ Insufficient funds (expected)")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


class TestScenarioSellSuccess(BaseTestScenario):
    """
    Сценарий: Успешная продажа акций.
    1. Регистрация
    2. Логин
    3. Депозит USD (10000-50000)
    4. Депозит акций
    5. Создание заказа на продажу (акций достаточно)
    """

    async def create_sell_order(self) -> bool:
        """Создает заказ на продажу."""
        print("\n" + "=" * 60)
        print("STEP 5: Create SELL order (sufficient shares)")
        print("=" * 60)

        self.order_quantity = round(self.shares_amount * 0.5, 2)
        self.order_price = round(random.uniform(50, 200), 2)

        print(f"\n📈 Creating SELL order:")
        print(f"   User ID: {self.user_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Side: SELL")
        print(f"   Type: LIMIT")
        print(f"   Price: ${self.order_price:.2f}")
        print(f"   Quantity: {self.order_quantity}")
        print(f"   Available shares: {self.shares_amount:.2f}")

        if self.order_quantity > self.shares_amount:
            print(f"\n   ⚠️  Order quantity exceeds available shares!")
            return False

        idempotency_key = str(uuid.uuid4())

        result = await self.order_client.create_order(
            user_id=self.user_id,
            symbol=self.symbol,
            side="SELL",
            order_type="LIMIT",
            idempotency_key=idempotency_key,
            price=self.order_price,
            quantity=self.order_quantity,
        )

        if not result["success"]:
            print(f"\n❌ Order creation failed: {result.get('error')}")
            return False

        self.order_id = result["order_id"]
        print(f"\n   ✅ SELL order created successfully!")
        print(f"      Order ID: {self.order_id}")
        print(f"      Status: {result['status']}")

        return True

    async def run(self):
        """Запускает сценарий."""
        print("\n" + "=" * 60)
        print("🚀 TEST SCENARIO: SELL ORDER (SUFFICIENT SHARES)")
        print("=" * 60)

        try:
            if not await self.register_user():
                return False
            if not await self.login_user():
                return False
            if not await self.deposit_balance():
                return False
            if not await self.deposit_shares():
                return False
            if not await self.create_sell_order():
                return False

            await self.verify_balance()

            print("\n" + "=" * 60)
            print("✅ TEST COMPLETED SUCCESSFULLY!")
            print("=" * 60)
            print(f"\n📝 Summary:")
            print(f"   User: {self.test_user['username']}")
            print(f"   Balance: ${self.deposit_amount:,.2f}")
            print(f"   Shares: {self.shares_amount:.2f} {self.symbol}")
            print(
                f"   Order: SELL {self.order_quantity} {self.symbol} @ ${self.order_price:.2f}"
            )
            print(f"   Order ID: {self.order_id}")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


class TestScenarioSellInsufficientShares(BaseTestScenario):
    """
    Сценарий: Продажа акций с недостаточным количеством (ошибка).
    1. Регистрация
    2. Логин
    3. Депозит USD (10000-50000)
    4. Создание заказа на продажу (акций НЕ хватает) → ожидается ошибка
    """

    async def create_sell_order_insufficient(self) -> bool:
        """Создает заказ на продажу с недостаточным количеством акций."""
        print("\n" + "=" * 60)
        print("STEP 4: Create SELL order (insufficient shares - should fail)")
        print("=" * 60)

        # Не пополняем акции, сразу пытаемся продать
        shares_available = 0.0
        self.order_quantity = round(random.uniform(10, 100), 2)
        self.order_price = round(random.uniform(50, 200), 2)

        print(f"\n📈 Attempting SELL order:")
        print(f"   User ID: {self.user_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Side: SELL")
        print(f"   Type: LIMIT")
        print(f"   Price: ${self.order_price:.2f}")
        print(f"   Quantity: {self.order_quantity}")
        print(f"   Available shares: {shares_available:.2f}")
        print(
            f"\n   💡 Expected: Order creation should FAIL with insufficient shares error"
        )

        idempotency_key = str(uuid.uuid4())

        result = await self.order_client.create_order(
            user_id=self.user_id,
            symbol=self.symbol,
            side="SELL",
            order_type="LIMIT",
            idempotency_key=idempotency_key,
            price=self.order_price,
            quantity=self.order_quantity,
        )

        if result["success"]:
            print(f"\n   ❌ Unexpected: Order was created successfully!")
            print(f"      Order ID: {result['order_id']}")
            print(f"      Status: {result['status']}")

            # Отменяем заказ для очистки
            print(f"\n   🔄 Cleaning up - cancelling order...")
            cancel_result = await self.order_client.cancel_order(
                user_id=self.user_id,
                order_id=result["order_id"],
            )
            if cancel_result["success"]:
                print(f"      ✅ Order cancelled")
            else:
                print(f"      ❌ Failed to cancel: {cancel_result.get('error')}")

            return False

        print(f"\n   ✅ Expected error occurred!")
        print(f"      Error: {result.get('error')}")
        print(f"      Code: {result.get('code')}")

        return True

    async def run(self):
        """Запускает сценарий."""
        print("\n" + "=" * 60)
        print("🚀 TEST SCENARIO: SELL ORDER (INSUFFICIENT SHARES - SHOULD FAIL)")
        print("=" * 60)

        try:
            if not await self.register_user():
                return False
            if not await self.login_user():
                return False
            if not await self.deposit_balance():
                return False
            if not await self.create_sell_order_insufficient():
                return False

            await self.verify_balance()

            print("\n" + "=" * 60)
            print("✅ TEST COMPLETED SUCCESSFULLY!")
            print("=" * 60)
            print(f"\n📝 Summary:")
            print(f"   User: {self.test_user['username']}")
            print(f"   Balance: ${self.deposit_amount:,.2f}")
            print(
                f"   Attempted: SELL {self.order_quantity} {self.symbol} @ ${self.order_price:.2f}"
            )
            print("   Result: ❌ Insufficient shares (expected)")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


class TestScenarioBuyAndCancel(BaseTestScenario):
    """
    Сценарий: Создание и отмена заказа на покупку.
    1. Регистрация
    2. Логин
    3. Депозит USD (10000-50000)
    4. Создание заказа на покупку
    5. Отмена заказа
    """

    async def create_buy_order(self) -> bool:
        """Создает заказ на покупку."""
        print("\n" + "=" * 60)
        print("STEP 4: Create BUY order")
        print("=" * 60)

        self.order_quantity = round(random.uniform(1, 10), 2)
        self.order_price = round(random.uniform(50, 200), 2)
        total_cost = self.order_price * self.order_quantity

        print(f"\n📈 Creating BUY order:")
        print(f"   User ID: {self.user_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Side: BUY")
        print(f"   Type: LIMIT")
        print(f"   Price: ${self.order_price:.2f}")
        print(f"   Quantity: {self.order_quantity}")
        print(f"   Total cost: ${total_cost:,.2f}")

        if total_cost > self.deposit_amount:
            print(f"\n   ⚠️  Total cost exceeds balance! Adjusting...")
            self.order_quantity = self.deposit_amount / self.order_price * 0.5
            print(f"   New quantity: {self.order_quantity:.2f}")

        idempotency_key = str(uuid.uuid4())

        result = await self.order_client.create_order(
            user_id=self.user_id,
            symbol=self.symbol,
            side="BUY",
            order_type="LIMIT",
            idempotency_key=idempotency_key,
            price=self.order_price,
            quantity=self.order_quantity,
        )

        if not result["success"]:
            print(f"\n❌ Order creation failed: {result.get('error')}")
            return False

        self.order_id = result["order_id"]
        print(f"\n   ✅ BUY order created!")
        print(f"      Order ID: {self.order_id}")
        print(f"      Status: {result['status']}")

        return True

    async def cancel_order(self) -> bool:
        """Отменяет заказ."""
        print("\n" + "=" * 60)
        print("STEP 5: Cancel order")
        print("=" * 60)

        print(f"\n🔍 Cancelling order:")
        print(f"   Order ID: {self.order_id}")
        print(f"   User ID: {self.user_id}")

        result = await self.order_client.cancel_order(
            user_id=self.user_id,
            order_id=self.order_id,
        )

        if not result["success"]:
            print(f"\n❌ Order cancellation failed: {result.get('error')}")
            return False

        print(f"\n   ✅ Order cancelled successfully!")
        print(f"      Order ID: {result['order_id']}")
        print(f"      Status: {result['status']}")
        print(f"      Message: {result['message']}")

        return True

    async def verify_order_status(self) -> bool:
        """Проверяет статус заказа после отмены."""
        print("\n" + "=" * 60)
        print("Verifying order status after cancellation")
        print("=" * 60)

        result = await self.order_client.get_order(
            user_id=self.user_id,
            order_id=self.order_id,
        )

        if not result["success"]:
            print(f"\n❌ Failed to get order: {result.get('error')}")
            return False

        print(f"\n📊 Order status:")
        print(f"   Order ID: {result['order_id']}")
        print(f"   Status: {result['status']}")
        print(f"   Symbol: {result['symbol']}")
        print(f"   Side: {result['side']}")
        print(f"   Price: ${result['price']:.2f}")
        print(f"   Quantity: {result['quantity']}")
        print(f"   Filled: {result['filled_quantity']}")

        # Проверяем, что статус заказа - CANCELLED
        if result["status"].upper() == "CANCELLED":
            print(f"\n   ✅ Order status is CANCELLED (expected)")
            return True
        else:
            print(f"\n   ⚠️  Order status is {result['status']} (expected CANCELLED)")
            return False

    async def run(self):
        """Запускает сценарий."""
        print("\n" + "=" * 60)
        print("🚀 TEST SCENARIO: BUY ORDER WITH CANCELLATION")
        print("=" * 60)

        try:
            if not await self.register_user():
                return False
            if not await self.login_user():
                return False
            if not await self.deposit_balance():
                return False
            if not await self.create_buy_order():
                return False
            if not await self.cancel_order():
                return False
            if not await self.verify_order_status():
                return False

            await self.verify_balance()

            print("\n" + "=" * 60)
            print("✅ TEST COMPLETED SUCCESSFULLY!")
            print("=" * 60)
            print(f"\n📝 Summary:")
            print(f"   User: {self.test_user['username']}")
            print(f"   Balance: ${self.deposit_amount:,.2f}")
            print(
                f"   Order: BUY {self.order_quantity} {self.symbol} @ ${self.order_price:.2f}"
            )
            print(f"   Order ID: {self.order_id}")
            print(f"   Status: CANCELLED ✓")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


class TestScenarioSellAndCancel(BaseTestScenario):
    """
    Сценарий: Создание и отмена заказа на продажу.
    1. Регистрация
    2. Логин
    3. Депозит USD (10000-50000)
    4. Пополнение акций
    5. Создание заказа на продажу
    6. Отмена заказа
    """

    async def create_sell_order(self) -> bool:
        """Создает заказ на продажу."""
        print("\n" + "=" * 60)
        print("STEP 5: Create SELL order")
        print("=" * 60)

        self.order_quantity = round(self.shares_amount * 0.5, 2)
        self.order_price = round(random.uniform(50, 200), 2)

        print(f"\n📈 Creating SELL order:")
        print(f"   User ID: {self.user_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Side: SELL")
        print(f"   Type: LIMIT")
        print(f"   Price: ${self.order_price:.2f}")
        print(f"   Quantity: {self.order_quantity}")
        print(f"   Available shares: {self.shares_amount:.2f}")

        idempotency_key = str(uuid.uuid4())

        result = await self.order_client.create_order(
            user_id=self.user_id,
            symbol=self.symbol,
            side="SELL",
            order_type="LIMIT",
            idempotency_key=idempotency_key,
            price=self.order_price,
            quantity=self.order_quantity,
        )

        if not result["success"]:
            print(f"\n❌ Order creation failed: {result.get('error')}")
            return False

        self.order_id = result["order_id"]
        print(f"\n   ✅ SELL order created!")
        print(f"      Order ID: {self.order_id}")
        print(f"      Status: {result['status']}")

        return True

    async def cancel_order(self) -> bool:
        """Отменяет заказ."""
        print("\n" + "=" * 60)
        print("STEP 6: Cancel order")
        print("=" * 60)

        print(f"\n🔍 Cancelling order:")
        print(f"   Order ID: {self.order_id}")
        print(f"   User ID: {self.user_id}")

        result = await self.order_client.cancel_order(
            user_id=self.user_id,
            order_id=self.order_id,
        )

        if not result["success"]:
            print(f"\n❌ Order cancellation failed: {result.get('error')}")
            return False

        print(f"\n   ✅ Order cancelled successfully!")
        print(f"      Order ID: {result['order_id']}")
        print(f"      Status: {result['status']}")
        print(f"      Message: {result['message']}")

        return True

    async def verify_order_status(self) -> bool:
        """Проверяет статус заказа после отмены."""
        print("\n" + "=" * 60)
        print("Verifying order status after cancellation")
        print("=" * 60)

        result = await self.order_client.get_order(
            user_id=self.user_id,
            order_id=self.order_id,
        )

        if not result["success"]:
            print(f"\n❌ Failed to get order: {result.get('error')}")
            return False

        print(f"\n📊 Order status:")
        print(f"   Order ID: {result['order_id']}")
        print(f"   Status: {result['status']}")
        print(f"   Symbol: {result['symbol']}")
        print(f"   Side: {result['side']}")
        print(f"   Price: ${result['price']:.2f}")
        print(f"   Quantity: {result['quantity']}")
        print(f"   Filled: {result['filled_quantity']}")

        if result["status"].upper() == "CANCELLED":
            print(f"\n   ✅ Order status is CANCELLED (expected)")
            return True
        else:
            print(f"\n   ⚠️  Order status is {result['status']} (expected CANCELLED)")
            return False

    async def run(self):
        """Запускает сценарий."""
        print("\n" + "=" * 60)
        print("🚀 TEST SCENARIO: SELL ORDER WITH CANCELLATION")
        print("=" * 60)

        try:
            if not await self.register_user():
                return False
            if not await self.login_user():
                return False
            if not await self.deposit_balance():
                return False
            if not await self.deposit_shares():
                return False
            if not await self.create_sell_order():
                return False
            if not await self.cancel_order():
                return False
            if not await self.verify_order_status():
                return False

            await self.verify_balance()

            print("\n" + "=" * 60)
            print("✅ TEST COMPLETED SUCCESSFULLY!")
            print("=" * 60)
            print(f"\n📝 Summary:")
            print(f"   User: {self.test_user['username']}")
            print(f"   Balance: ${self.deposit_amount:,.2f}")
            print(f"   Shares: {self.shares_amount:.2f} {self.symbol}")
            print(
                f"   Order: SELL {self.order_quantity} {self.symbol} @ ${self.order_price:.2f}"
            )
            print(f"   Order ID: {self.order_id}")
            print(f"   Status: CANCELLED ✓")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


# ==================== ЗАПУСК ВСЕХ ТЕСТОВ ====================


async def run_all_tests():
    """Запускает все тестовые сценарии."""
    print("\n" + "=" * 70)
    print("🚀 RUNNING ALL TEST SCENARIOS")
    print("=" * 70)

    test_results = []

    # Список всех тестов
    test_scenarios = [
        ("BUY Success", TestScenarioBuySuccess),
        ("BUY Insufficient Funds", TestScenarioBuyInsufficientFunds),
        ("SELL Success", TestScenarioSellSuccess),
        ("SELL Insufficient Shares", TestScenarioSellInsufficientShares),
        ("BUY with Cancel", TestScenarioBuyAndCancel),
        ("SELL with Cancel", TestScenarioSellAndCancel),
    ]

    for i, (name, test_class) in enumerate(test_scenarios, 1):
        print(f"\n\n{'=' * 70}")
        print(f"TEST {i}/{len(test_scenarios)}: {name}")
        print(f"{'=' * 70}")

        async with test_class() as test:
            result = await test.run()
            test_results.append({"name": name, "success": result})

    # Итоговый отчет
    print("\n\n" + "=" * 70)
    print("📊 TEST RESULTS SUMMARY")
    print("=" * 70)

    passed = sum(1 for r in test_results if r["success"])
    total = len(test_results)

    for result in test_results:
        status = "✅ PASSED" if result["success"] else "❌ FAILED"
        print(f"   {status} - {result['name']}")

    print(f"\n   Total: {passed}/{total} tests passed")

    if passed == total:
        print("\n🎉 ALL TESTS PASSED!")
    else:
        print(f"\n⚠️  {total - passed} test(s) failed")

    return passed == total


# ==================== COMMAND LINE ====================


async def main():
    """Основная функция."""
    import argparse

    parser = argparse.ArgumentParser(
        description="Full test scenarios for trading platform"
    )
    parser.add_argument(
        "--auth-url",
        default="http://10.104.21.251",
        help="Auth Service URL",
    )
    parser.add_argument(
        "--account-host",
        default="10.104.21.251",
        help="Account Service host",
    )
    parser.add_argument(
        "--account-port",
        type=int,
        default=80,
        help="Account Service port",
    )
    parser.add_argument(
        "--order-host",
        default="10.104.21.251",
        help="Order Service host",
    )
    parser.add_argument(
        "--order-port",
        type=int,
        default=80,
        help="Order Service port",
    )
    parser.add_argument(
        "--test",
        choices=[
            "buy-success",
            "sell-success",
            "buy-insufficient",
            "sell-insufficient",
            "buy-cancel",
            "sell-cancel",
            "all",
        ],
        default="all",
        help="Test scenario to run",
    )

    args = parser.parse_args()

    # Обновляем глобальные настройки
    global \
        AUTH_SERVICE_URL, \
        ACCOUNT_SERVICE_HOST, \
        ACCOUNT_SERVICE_PORT, \
        ORDER_SERVICE_HOST, \
        ORDER_SERVICE_PORT

    AUTH_SERVICE_URL = args.auth_url
    ACCOUNT_SERVICE_HOST = args.account_host
    ACCOUNT_SERVICE_PORT = args.account_port
    ORDER_SERVICE_HOST = args.order_host
    ORDER_SERVICE_PORT = args.order_port

    # Запускаем выбранный тест
    if args.test == "all":
        await run_all_tests()
    else:
        test_map = {
            "buy-success": TestScenarioBuySuccess,
            "buy-insufficient": TestScenarioBuyInsufficientFunds,
            "sell-success": TestScenarioSellSuccess,
            "sell-insufficient": TestScenarioSellInsufficientShares,
            "buy-cancel": TestScenarioBuyAndCancel,
            "sell-cancel": TestScenarioSellAndCancel,
        }

        test_class = test_map.get(args.test)
        if test_class:
            async with test_class() as test:
                await test.run()


if __name__ == "__main__":
    asyncio.run(main())
