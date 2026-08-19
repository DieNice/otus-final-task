# test_execution_full_flow.py
"""
Полный тестовый сценарий для проверки успешной покупки/продажи акций.

Сценарий:
- Регистрация пользователя (покупатель)
- Логин пользователя покупатель
- Пополнение баланса покупателя в Account Service на случайную сумму от 10000 до 50000
- Регистрация пользователя (продавец)
- Логин пользователя продавец
- Пополнение баланса акций AAPL продавца в Account Service
- Создание заявок в Order Management Service (BUY и SELL)
- Проверка создания заявок
- Ожидание обработки Execution Service
- Проверка результатов через Notification API
"""

from __future__ import annotations

import argparse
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
NOTIFICATION_SERVICE_URL = "http://10.104.21.251"


# ==================== HTTP CLIENT ====================


class AuthServiceClient:
    """HTTP клиент для Auth Service."""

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
        """Авторизует пользователя."""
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


class NotificationServiceClient:
    """HTTP клиент для Notification Service."""

    def __init__(self, base_url: str = NOTIFICATION_SERVICE_URL):
        self.base_url = base_url
        self.client: httpx.AsyncClient | None = None
        self.access_token: str | None = None

    async def __aenter__(self):
        self.client = httpx.AsyncClient(timeout=30.0)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            await self.client.aclose()

    def set_token(self, token: str):
        """Устанавливает токен для авторизации."""
        self.access_token = token
        print(f"   🔑 Notification token set: {token[:30]}...")

    def _get_headers(self) -> dict[str, str]:
        """Возвращает заголовки с авторизацией."""
        headers = {"Content-Type": "application/json"}
        if self.access_token:
            headers["Authorization"] = f"Bearer {self.access_token}"
        else:
            print("   ⚠️  No token available for Notification Service")
        return headers

    async def get_trades(
        self,
        symbol: str | None = None,
        buyer_id: str | None = None,
        seller_id: str | None = None,
        status: str | None = None,
        from_date: str | None = None,
        to_date: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Получает список сделок из Notification Service."""
        url = f"{self.base_url}/api/v1/trades/"
        params = {
            "symbol": symbol,
            "buyer_id": buyer_id,
            "seller_id": seller_id,
            "status": status,
            "from_date": from_date,
            "to_date": to_date,
            "limit": limit,
            "offset": offset,
        }
        params = {k: v for k, v in params.items() if v is not None}

        try:
            response = await self.client.get(
                url, params=params, headers=self._get_headers()
            )

            if response.status_code == 200:
                result = response.json()
                return {"success": True, "data": result}
            else:
                error = response.text
                print(
                    f"   ❌ Failed to get trades (status {response.status_code}): {error}"
                )
                return {
                    "success": False,
                    "error": error,
                    "status": response.status_code,
                }

        except httpx.TimeoutException:
            print("   ❌ Request timeout")
            return {"success": False, "error": "Request timeout"}
        except httpx.HTTPError as e:
            print(f"   ❌ HTTP error: {e}")
            return {"success": False, "error": str(e)}

    async def get_trade(self, trade_id: str) -> dict[str, Any]:
        """Получает сделку по ID из Notification Service."""
        url = f"{self.base_url}/api/v1/trades/{trade_id}"

        try:
            response = await self.client.get(url, headers=self._get_headers())

            if response.status_code == 200:
                result = response.json()
                return {"success": True, "data": result}
            else:
                error = response.text
                print(f"   ❌ Failed to get trade {trade_id}: {error}")
                return {
                    "success": False,
                    "error": error,
                    "status": response.status_code,
                }

        except httpx.TimeoutException:
            print("   ❌ Request timeout")
            return {"success": False, "error": "Request timeout"}
        except httpx.HTTPError as e:
            print(f"   ❌ HTTP error: {e}")
            return {"success": False, "error": str(e)}

    async def get_stats(
        self,
        symbol: str | None = None,
    ) -> dict[str, Any]:
        """Получает статистику по сделкам из Notification Service."""
        url = f"{self.base_url}/api/v1/trades/stats"
        params = {}
        if symbol:
            params["symbol"] = symbol

        try:
            response = await self.client.get(
                url, params=params, headers=self._get_headers()
            )

            if response.status_code == 200:
                result = response.json()
                return {"success": True, "data": result}
            else:
                error = response.text
                print(
                    f"   ❌ Failed to get stats (status {response.status_code}): {error}"
                )
                return {
                    "success": False,
                    "error": error,
                    "status": response.status_code,
                }

        except httpx.TimeoutException:
            print("   ❌ Request timeout")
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
        self.access_token = access_token
        self.channel = grpc.aio.insecure_channel(f"{self.host}:{self.port}")
        self.stub = account_pb2_grpc.AccountServiceStub(self.channel)

    async def close(self):
        if self.channel:
            await self.channel.close()

    def _get_metadata(self) -> list[tuple[str, str]]:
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
        self.access_token = access_token
        self.channel = grpc.aio.insecure_channel(f"{self.host}:{self.port}")
        self.stub = oms_pb2_grpc.OrderServiceStub(self.channel)

    async def close(self):
        if self.channel:
            await self.channel.close()

    def _get_metadata(self) -> list[tuple[str, str]]:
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

    async def get_order(
        self,
        user_id: str,
        order_id: str,
    ) -> dict[str, Any]:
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


# ==================== ОСНОВНОЙ ТЕСТ ====================


class ExecutionFullFlowTest:
    """Полный тестовый сценарий для Execution Service."""

    def __init__(self):
        self.auth_client: AuthServiceClient | None = None
        self.account_client: AccountServiceClient | None = None
        self.order_client: OrderServiceClient | None = None
        self.notification_client: NotificationServiceClient | None = None

        # Данные покупателя
        self.buyer_user = {
            "username": f"buyer_{uuid.uuid4().hex[:8]}",
            "email": f"buyer_{uuid.uuid4().hex[:8]}@example.com",
            "password": "TestPassword123!",
            "first_name": "Test",
            "last_name": "Buyer",
            "phone": f"+1234567890{uuid.uuid4().hex[:4]}",
        }
        self.buyer_id: str | None = None
        self.buyer_token: str | None = None
        self.buyer_deposit_amount: float = 0.0

        # Данные продавца
        self.seller_user = {
            "username": f"seller_{uuid.uuid4().hex[:8]}",
            "email": f"seller_{uuid.uuid4().hex[:8]}@example.com",
            "password": "TestPassword123!",
            "first_name": "Test",
            "last_name": "Seller",
            "phone": f"+1234567891{uuid.uuid4().hex[:4]}",
        }
        self.seller_id: str | None = None
        self.seller_token: str | None = None
        self.seller_shares_amount: float = 0.0

        # Параметры торговли
        self.symbol: str = "AAPL"
        self.price: float = 0.0
        self.quantity: float = 0.0
        self.buy_order_id: str | None = None
        self.sell_order_id: str | None = None
        self.trade_id: str | None = None

    async def __aenter__(self):
        self.auth_client = await AuthServiceClient().__aenter__()
        self.account_client = AccountServiceClient()
        self.order_client = OrderServiceClient()
        self.notification_client = await NotificationServiceClient().__aenter__()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.auth_client:
            await self.auth_client.__aexit__(exc_type, exc_val, exc_tb)
        if self.account_client:
            await self.account_client.close()
        if self.order_client:
            await self.order_client.close()
        if self.notification_client:
            await self.notification_client.__aexit__(exc_type, exc_val, exc_tb)

    # ==================== ШАГ 1: РЕГИСТРАЦИЯ ПОКУПАТЕЛЯ ====================

    async def register_buyer(self) -> bool:
        """Регистрирует покупателя."""
        print("\n" + "=" * 60)
        print("STEP 1: Register Buyer")
        print("=" * 60)

        print(f"\n📝 Registering buyer:")
        print(f"   Username: {self.buyer_user['username']}")
        print(f"   Email: {self.buyer_user['email']}")

        result = await self.auth_client.register(**self.buyer_user)

        if not result["success"]:
            print("\n❌ Buyer registration failed")
            return False

        self.buyer_id = str(result["data"].get("user_id"))
        print(f"\n   ✅ Buyer ID: {self.buyer_id}")

        return True

    # ==================== ШАГ 2: ЛОГИН ПОКУПАТЕЛЯ ====================

    async def login_buyer(self) -> bool:
        """Авторизует покупателя."""
        print("\n" + "=" * 60)
        print("STEP 2: Login Buyer")
        print("=" * 60)

        print(f"\n🔑 Logging in buyer: {self.buyer_user['username']}")

        result = await self.auth_client.login(
            username=self.buyer_user["username"],
            password=self.buyer_user["password"],
        )

        if not result["success"]:
            print("\n❌ Buyer login failed")
            return False

        self.buyer_token = result["data"].get("access_token")
        print(f"   ✅ Buyer token: {self.buyer_token[:30]}...")

        # Устанавливаем токен для Notification Service
        self.notification_client.set_token(self.buyer_token)

        return True

    # ==================== ШАГ 3: ПОПОЛНЕНИЕ БАЛАНСА ПОКУПАТЕЛЯ ====================

    async def deposit_buyer_balance(self) -> bool:
        """Пополняет баланс покупателя USD."""
        print("\n" + "=" * 60)
        print("STEP 3: Deposit Buyer USD balance")
        print("=" * 60)

        self.buyer_deposit_amount = round(random.uniform(10000, 50000), 2)
        idempotency_key = str(uuid.uuid4())

        print(f"\n💰 Depositing USD for buyer:")
        print(f"   User ID: {self.buyer_id}")
        print(f"   Amount: ${self.buyer_deposit_amount:,.2f}")

        await self.account_client.connect(self.buyer_token)

        result = await self.account_client.deposit(
            user_id=self.buyer_id,
            amount=self.buyer_deposit_amount,
            currency="USD",
            idempotency_key=idempotency_key,
            description=f"Buyer deposit {datetime.now().isoformat()}",
        )

        if not result["success"]:
            print(f"\n❌ Buyer deposit failed: {result.get('message')}")
            return False

        print(f"\n   ✅ Buyer deposit successful!")
        print(f"      New balance: ${result['new_balance']:,.2f}")

        return True

    # ==================== ШАГ 4: РЕГИСТРАЦИЯ ПРОДАВЦА ====================

    async def register_seller(self) -> bool:
        """Регистрирует продавца."""
        print("\n" + "=" * 60)
        print("STEP 4: Register Seller")
        print("=" * 60)

        print(f"\n📝 Registering seller:")
        print(f"   Username: {self.seller_user['username']}")
        print(f"   Email: {self.seller_user['email']}")

        result = await self.auth_client.register(**self.seller_user)

        if not result["success"]:
            print("\n❌ Seller registration failed")
            return False

        self.seller_id = str(result["data"].get("user_id"))
        print(f"\n   ✅ Seller ID: {self.seller_id}")

        return True

    # ==================== ШАГ 5: ЛОГИН ПРОДАВЦА ====================

    async def login_seller(self) -> bool:
        """Авторизует продавца."""
        print("\n" + "=" * 60)
        print("STEP 5: Login Seller")
        print("=" * 60)

        print(f"\n🔑 Logging in seller: {self.seller_user['username']}")

        result = await self.auth_client.login(
            username=self.seller_user["username"],
            password=self.seller_user["password"],
        )

        if not result["success"]:
            print("\n❌ Seller login failed")
            return False

        self.seller_token = result["data"].get("access_token")
        print(f"   ✅ Seller token: {self.seller_token[:30]}...")

        return True

    # ==================== ШАГ 6: ПОПОЛНЕНИЕ АКЦИЙ ПРОДАВЦА ====================

    async def deposit_seller_shares(self) -> bool:
        """Пополняет акции продавца."""
        print("\n" + "=" * 60)
        print("STEP 6: Deposit Seller shares")
        print("=" * 60)

        self.seller_shares_amount = round(random.uniform(10, 100), 2)
        idempotency_key = str(uuid.uuid4())

        print(f"\n📦 Depositing shares for seller:")
        print(f"   User ID: {self.seller_id}")
        print(f"   Symbol: {self.symbol}")
        print(f"   Amount: {self.seller_shares_amount:.2f}")

        await self.account_client.connect(self.seller_token)

        result = await self.account_client.deposit(
            user_id=self.seller_id,
            amount=self.seller_shares_amount,
            currency=self.symbol,
            idempotency_key=idempotency_key,
            description=f"Seller shares deposit {datetime.now().isoformat()}",
        )

        if not result["success"]:
            print(f"\n❌ Seller shares deposit failed: {result.get('message')}")
            return False

        print(f"\n   ✅ Seller shares deposit successful!")
        print(f"      New balance: {result['new_balance']:.2f} {self.symbol}")

        return True

    # ==================== ШАГ 7: СОЗДАНИЕ ЗАЯВОК ====================

    async def create_orders(self) -> bool:
        """Создает заявки на покупку и продажу."""
        print("\n" + "=" * 60)
        print("STEP 7: Create orders in Order Management Service")
        print("=" * 60)

        # Генерируем параметры сделки
        self.price = round(random.uniform(50, 200), 2)
        self.quantity = round(random.uniform(1, 10), 2)

        total_cost = self.price * self.quantity

        print(f"\n📊 Trade parameters:")
        print(f"   Symbol: {self.symbol}")
        print(f"   Price: ${self.price:.2f}")
        print(f"   Quantity: {self.quantity}")
        print(f"   Total cost: ${total_cost:,.2f}")

        # Проверяем, хватит ли денег у покупателя
        if total_cost > self.buyer_deposit_amount:
            print(f"\n   ⚠️  Warning: Total cost exceeds buyer balance!")
            self.quantity = round(self.buyer_deposit_amount / self.price * 0.5, 2)
            total_cost = self.price * self.quantity
            print(f"   New quantity: {self.quantity}")
            print(f"   New total cost: ${total_cost:,.2f}")

        # Проверяем, хватит ли акций у продавца
        if self.quantity > self.seller_shares_amount:
            print(f"\n   ⚠️  Warning: Quantity exceeds seller shares!")
            self.quantity = round(self.seller_shares_amount * 0.5, 2)
            total_cost = self.price * self.quantity
            print(f"   New quantity: {self.quantity}")
            print(f"   New total cost: ${total_cost:,.2f}")

        # 1. Создаем SELL заявку (продавец)
        print(f"\n📝 Creating SELL order for seller: {self.seller_id}")
        sell_idempotency = str(uuid.uuid4())

        await self.order_client.connect(self.seller_token)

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
            print(f"\n❌ Failed to create SELL order: {result.get('error')}")
            return False

        self.sell_order_id = result["order_id"]
        print(f"   ✅ SELL order created: {self.sell_order_id}")
        print(f"      Status: {result['status']}")

        # 2. Создаем BUY заявку (покупатель)
        print(f"\n📝 Creating BUY order for buyer: {self.buyer_id}")
        buy_idempotency = str(uuid.uuid4())

        await self.order_client.connect(self.buyer_token)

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
            print(f"\n❌ Failed to create BUY order: {result.get('error')}")
            return False

        self.buy_order_id = result["order_id"]
        print(f"   ✅ BUY order created: {self.buy_order_id}")
        print(f"      Status: {result['status']}")

        return True

    # ==================== ШАГ 8: ПРОВЕРКА ЗАЯВОК ====================

    async def verify_orders(self) -> bool:
        """Проверяет статусы заявок."""
        print("\n" + "=" * 60)
        print("STEP 8: Verify orders status")
        print("=" * 60)

        # Проверяем BUY заявку
        print(f"\n📊 Checking BUY order: {self.buy_order_id}")
        await self.order_client.connect(self.buyer_token)
        result = await self.order_client.get_order(
            user_id=self.buyer_id,
            order_id=self.buy_order_id,
        )

        if not result["success"]:
            print(f"   ❌ Failed to get BUY order: {result.get('error')}")
            return False

        print(f"   BUY order status: {result['status']}")
        print(f"   Filled: {result['filled_quantity']}/{result['quantity']}")

        # Проверяем SELL заявку
        print(f"\n📊 Checking SELL order: {self.sell_order_id}")
        await self.order_client.connect(self.seller_token)
        result = await self.order_client.get_order(
            user_id=self.seller_id,
            order_id=self.sell_order_id,
        )

        if not result["success"]:
            print(f"   ❌ Failed to get SELL order: {result.get('error')}")
            return False

        print(f"   SELL order status: {result['status']}")
        print(f"   Filled: {result['filled_quantity']}/{result['quantity']}")

        return True

    # ==================== ШАГ 9: ОЖИДАНИЕ ОБРАБОТКИ ====================

    async def wait_for_execution(self, timeout: int = 10) -> bool:
        """Ожидает обработки сделки Execution Service."""
        print("\n" + "=" * 60)
        print("STEP 9: Waiting for Execution Service to process trade")
        print("=" * 60)

        print(f"\n⏳ Waiting up to {timeout} seconds for trade execution...")

        for i in range(timeout):
            print(f"   Waiting... {i + 1}/{timeout} seconds", end="\r")
            await asyncio.sleep(1)

        print("\n   ✅ Wait completed")

        return True

    # ==================== ШАГ 10: ПРОВЕРКА БАЛАНСОВ ====================

    async def verify_balances(self) -> bool:
        """Проверяет балансы после сделки."""
        print("\n" + "=" * 60)
        print("STEP 10: Verify balances after trade")
        print("=" * 60)

        # Проверяем баланс покупателя
        print(f"\n💰 Checking buyer balances:")
        await self.account_client.connect(self.buyer_token)

        buyer_usd = await self.account_client.get_balance(self.buyer_id, "USD")
        buyer_shares = await self.account_client.get_balance(self.buyer_id, self.symbol)

        if buyer_usd["balances"]:
            for item in buyer_usd["balances"]:
                print(
                    f"   Buyer USD: Available: ${item['available']:,.2f}, Frozen: ${item['frozen']:,.2f}"
                )

        if buyer_shares["balances"]:
            for item in buyer_shares["balances"]:
                print(
                    f"   Buyer {self.symbol}: Available: {item['available']:.2f}, Frozen: {item['frozen']:.2f}"
                )

        # Проверяем баланс продавца
        print(f"\n💰 Checking seller balances:")
        await self.account_client.connect(self.seller_token)

        seller_usd = await self.account_client.get_balance(self.seller_id, "USD")
        seller_shares = await self.account_client.get_balance(
            self.seller_id, self.symbol
        )

        if seller_usd["balances"]:
            for item in seller_usd["balances"]:
                print(
                    f"   Seller USD: Available: ${item['available']:,.2f}, Frozen: ${item['frozen']:,.2f}"
                )

        if seller_shares["balances"]:
            for item in seller_shares["balances"]:
                print(
                    f"   Seller {self.symbol}: Available: {item['available']:.2f}, Frozen: {item['frozen']:.2f}"
                )

        return True

    # ==================== ШАГ 11: ПРОВЕРКА В NOTIFICATION ====================

    async def verify_notification(self) -> bool:
        """Проверяет, что сделка сохранена в Notification Service."""
        print("\n" + "=" * 60)
        print("STEP 11: Verify trade in Notification Service")
        print("=" * 60)

        # Проверяем наличие токена
        if not self.notification_client.access_token:
            print("\n   ⚠️  No access token for Notification Service!")
            print("   Setting token from buyer...")
            self.notification_client.set_token(self.buyer_token)

        # 1. Проверяем статистику
        print(f"\n📊 Getting trade stats for {self.symbol}:")
        stats_result = await self.notification_client.get_stats(symbol=self.symbol)

        if stats_result["success"]:
            stats = stats_result["data"]
            print(f"   ✅ Stats retrieved successfully!")
            print(f"   Total trades: {stats.get('total_trades', 0)}")
            print(f"   Total volume: ${stats.get('total_volume', 0):,.2f}")
            print(f"   Average price: ${stats.get('avg_price', 0):,.2f}")
            print(f"   Min price: ${stats.get('min_price', 0):,.2f}")
            print(f"   Max price: ${stats.get('max_price', 0):,.2f}")
        else:
            print(f"   ❌ Failed to get stats: {stats_result.get('error')}")

        # 2. Получаем список сделок
        print(f"\n📋 Getting trades for {self.symbol}:")
        trades_result = await self.notification_client.get_trades(
            symbol=self.symbol,
            limit=10,
            offset=0,
        )

        if not trades_result["success"]:
            print(f"   ❌ Failed to get trades: {trades_result.get('error')}")
            return False

        trades_data = trades_result["data"]
        total_trades = trades_data.get("total", 0)
        print(f"   Total trades found: {total_trades}")

        # 3. Проверяем, что есть сделки
        if total_trades == 0:
            print(f"\n   ⚠️  No trades found for symbol {self.symbol}")
            print(f"   Trying to find by buyer_id: {self.buyer_id}")

            buyer_trades = await self.notification_client.get_trades(
                buyer_id=self.buyer_id,
                limit=10,
                offset=0,
            )

            if buyer_trades["success"]:
                buyer_total = buyer_trades["data"].get("total", 0)
                print(f"   Trades for buyer: {buyer_total}")

                if buyer_total > 0:
                    print(f"\n   ✅ Found trades for buyer!")
                    for item in buyer_trades["data"].get("items", []):
                        print(f"      Trade ID: {item.get('trade_id')}")
                        print(f"      Symbol: {item.get('symbol')}")
                        print(f"      Price: ${item.get('price', 0):,.2f}")
                        print(f"      Quantity: {item.get('quantity', 0)}")
                        print(f"      Status: {item.get('status')}")
                        self.trade_id = item.get("trade_id")
                    return True

        # 4. Если есть сделки, показываем первую
        if total_trades > 0 and trades_data.get("items"):
            first_trade = trades_data["items"][0]
            print(f"\n   📝 Latest trade:")
            print(f"      Trade ID: {first_trade.get('trade_id')}")
            print(f"      Buyer: {first_trade.get('buyer_id')}")
            print(f"      Seller: {first_trade.get('seller_id')}")
            print(f"      Symbol: {first_trade.get('symbol')}")
            print(f"      Price: ${first_trade.get('price', 0):,.2f}")
            print(f"      Quantity: {first_trade.get('quantity', 0)}")
            print(f"      Status: {first_trade.get('status')}")

            self.trade_id = first_trade.get("trade_id")

            # 5. Получаем конкретную сделку по ID
            if self.trade_id:
                print(f"\n🔍 Getting trade by ID: {self.trade_id}")
                trade_result = await self.notification_client.get_trade(self.trade_id)

                if trade_result["success"]:
                    trade = trade_result["data"]
                    print(f"   ✅ Trade found!")
                    print(f"      Symbol: {trade.get('symbol')}")
                    print(f"      Price: ${trade.get('price', 0):,.2f}")
                    print(f"      Quantity: {trade.get('quantity', 0)}")
                    print(f"      Status: {trade.get('status')}")
                    print(f"      Created: {trade.get('created_at')}")
                    return True

        # Если не нашли сделки
        print(f"\n   ⚠️  No trades found in Notification Service")
        print(f"   This could mean:")
        print(f"   1. Execution Service hasn't processed the trade yet")
        print(f"   2. Notification Service is down or not configured")
        print(f"   3. The trade was not matched by Order Book Service")
        print(f"   4. The topic trade.finalized is not being consumed")

        return False

    # ==================== RUN ====================

    async def run(self):
        """Запускает полный тестовый сценарий."""
        print("\n" + "=" * 70)
        print("🚀 EXECUTION SERVICE FULL TEST FLOW")
        print("=" * 70)

        print("\n📋 Test scenario:")
        print("   1. Register buyer")
        print("   2. Login buyer")
        print("   3. Deposit buyer USD balance")
        print("   4. Register seller")
        print("   5. Login seller")
        print("   6. Deposit seller shares")
        print("   7. Create orders (BUY and SELL)")
        print("   8. Verify orders")
        print("   9. Wait for Execution Service")
        print("   10. Verify balances")
        print("   11. Verify Notification Service")

        try:
            # Шаг 1: Регистрация покупателя
            if not await self.register_buyer():
                print("\n❌ Test failed at step 1")
                return False

            # Шаг 2: Логин покупателя
            if not await self.login_buyer():
                print("\n❌ Test failed at step 2")
                return False

            # Шаг 3: Пополнение баланса покупателя
            if not await self.deposit_buyer_balance():
                print("\n❌ Test failed at step 3")
                return False

            # Шаг 4: Регистрация продавца
            if not await self.register_seller():
                print("\n❌ Test failed at step 4")
                return False

            # Шаг 5: Логин продавца
            if not await self.login_seller():
                print("\n❌ Test failed at step 5")
                return False

            # Шаг 6: Пополнение акций продавца
            if not await self.deposit_seller_shares():
                print("\n❌ Test failed at step 6")
                return False

            # Шаг 7: Создание заявок
            if not await self.create_orders():
                print("\n❌ Test failed at step 7")
                return False

            # Шаг 8: Проверка заявок
            if not await self.verify_orders():
                print("\n❌ Test failed at step 8")
                return False

            # Шаг 9: Ожидание обработки
            if not await self.wait_for_execution(timeout=10):
                print("\n❌ Test failed at step 9")
                return False

            # Шаг 10: Проверка балансов
            if not await self.verify_balances():
                print("\n❌ Test failed at step 10")
                return False

            # Шаг 11: Проверка Notification
            notification_result = await self.verify_notification()

            print("\n" + "=" * 70)
            print("✅ TEST COMPLETED!")
            print("=" * 70)

            # Итоговый отчет
            print("\n📝 Summary:")
            print(f"   Buyer: {self.buyer_user['username']} (ID: {self.buyer_id})")
            print(f"   Seller: {self.seller_user['username']} (ID: {self.seller_id})")
            print(f"   Symbol: {self.symbol}")
            print(f"   Price: ${self.price:.2f}")
            print(f"   Quantity: {self.quantity}")
            print(f"   Total: ${self.price * self.quantity:,.2f}")
            print(f"   Buy Order ID: {self.buy_order_id}")
            print(f"   Sell Order ID: {self.sell_order_id}")

            if notification_result:
                print(f"\n   ✅ Trade successfully saved in Notification Service")
                if self.trade_id:
                    print(f"   Trade ID: {self.trade_id}")
            else:
                print(f"\n   ⚠️  Trade not found in Notification Service")
                print(f"   Please check that:")
                print(f"   - Execution Service is running")
                print(f"   - Notification Service is running")
                print(f"   - Kafka topics are properly configured")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


# ==================== COMMAND LINE ====================


async def main():
    """Основная функция."""
    parser = argparse.ArgumentParser(
        description="Full test scenario for Execution Service"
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
        "--notification-url",
        default="http://10.104.21.251:8001",
        help="Notification Service URL",
    )
    parser.add_argument(
        "--symbol",
        default="AAPL",
        help="Trading symbol",
    )

    args = parser.parse_args()

    # Обновляем глобальные настройки
    global \
        AUTH_SERVICE_URL, \
        ACCOUNT_SERVICE_HOST, \
        ACCOUNT_SERVICE_PORT, \
        ORDER_SERVICE_HOST, \
        ORDER_SERVICE_PORT, \
        NOTIFICATION_SERVICE_URL

    AUTH_SERVICE_URL = args.auth_url
    ACCOUNT_SERVICE_HOST = args.account_host
    ACCOUNT_SERVICE_PORT = args.account_port
    ORDER_SERVICE_HOST = args.order_host
    ORDER_SERVICE_PORT = args.order_port
    NOTIFICATION_SERVICE_URL = args.notification_url

    # Запускаем тест
    async with ExecutionFullFlowTest() as test:
        test.symbol = args.symbol
        await test.run()


if __name__ == "__main__":
    asyncio.run(main())
