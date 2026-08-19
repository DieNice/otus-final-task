# test_full_scenario.py
"""
Полный тестовый сценарий:
1. Регистрация пользователя
2. Логин пользователя
3. Пополнение баланса на случайную сумму от 10000 до 50000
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
except ImportError:
    print("❌ Please generate gRPC code first:")
    print(
        "   python -m grpc_tools.protoc -I ./proto --python_out=./generated --grpc_python_out=./generated ./proto/account.proto"
    )
    raise


# ==================== КОНФИГУРАЦИЯ ====================

AUTH_SERVICE_URL = "http://10.104.21.251"
ACCOUNT_SERVICE_HOST = "10.104.21.251"
ACCOUNT_SERVICE_PORT = 80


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

    async def verify_token(self, token: str) -> dict[str, Any]:
        """Проверяет токен."""
        url = f"{self.base_url}/auth/verify"
        headers = {"Authorization": f"Bearer {token}"}

        try:
            response = await self.client.get(url, headers=headers)

            if response.status_code == 200:
                return {"success": True, "headers": dict(response.headers)}
            else:
                return {"success": False, "status": response.status_code}

        except httpx.TimeoutException:
            return {"success": False, "error": "Request timeout"}
        except httpx.HTTPError as e:
            return {"success": False, "error": str(e)}


# ==================== GRPC CLIENT ====================


class AccountServiceClient:
    """gRPC клиент для Account Service с поддержкой JWT токенов."""

    def __init__(
        self, host: str = ACCOUNT_SERVICE_HOST, port: int = ACCOUNT_SERVICE_PORT
    ):
        self.host = host
        self.port = port
        self.channel: grpc.aio.Channel | None = None
        self.stub: account_pb2_grpc.AccountServiceStub | None = None
        self.access_token: str | None = None

    def set_token(self, token: str):
        """Устанавливает JWT токен для аутентификации."""
        self.access_token = token

    def _get_metadata(self) -> tuple:
        """Возвращает metadata с токеном для gRPC запроса."""
        if self.access_token:
            return (("authorization", f"Bearer {self.access_token}"),)
        return ()

    async def connect(self):
        """Устанавливает соединение с gRPC сервером."""
        self.channel = grpc.aio.insecure_channel(f"{self.host}:{self.port}")
        self.stub = account_pb2_grpc.AccountServiceStub(self.channel)

    async def close(self):
        """Закрывает gRPC канал."""
        if self.channel:
            await self.channel.close()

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

            # Передаем токен в metadata
            response = await self.stub.Deposit(
                request, timeout=5.0, metadata=self._get_metadata()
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
                request, timeout=5.0, metadata=self._get_metadata()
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

    async def get_transaction_history(
        self,
        user_id: str,
        currency: str | None = None,
        limit: int = 10,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Получает историю транзакций пользователя."""
        if not self.stub:
            await self.connect()

        try:
            request = account_pb2.TransactionHistoryRequest(
                user_id=user_id,
                limit=limit,
                offset=offset,
            )
            if currency:
                request.currency = currency

            response = await self.stub.GetTransactionHistory(
                request, timeout=5.0, metadata=self._get_metadata()
            )

            transactions = []
            for item in response.transactions:
                transactions.append(
                    {
                        "transaction_id": item.transaction_id,
                        "transaction_type": item.transaction_type,
                        "amount": item.amount,
                        "currency": item.currency,
                        "reference_id": item.reference_id,
                        "description": item.description,
                        "created_at": item.created_at.ToDatetime().isoformat()
                        if item.created_at
                        else None,
                        "balance_after": item.balance_after,
                    }
                )

            return {
                "transactions": transactions,
                "total": response.total,
                "limit": response.limit,
                "offset": response.offset,
            }

        except grpc.aio.AioRpcError as e:
            print(f"   ❌ gRPC Error: {e.code()} - {e.details()}")
            return {"transactions": [], "total": 0, "limit": limit, "offset": offset}

    async def reserve_funds(
        self,
        user_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        reference_id: str,
    ) -> dict[str, Any]:
        """Резервирует средства."""
        if not self.stub:
            await self.connect()

        try:
            request = account_pb2.ReserveRequest(
                user_id=user_id,
                amount=amount,
                currency=currency,
                idempotency_key=idempotency_key,
                reference_id=reference_id,
            )

            response = await self.stub.ReserveFunds(
                request, timeout=5.0, metadata=self._get_metadata()
            )

            return {
                "success": response.success,
                "message": response.message,
                "new_frozen": response.new_frozen,
                "new_available": response.new_available,
            }

        except grpc.aio.AioRpcError as e:
            print(f"   ❌ gRPC Error: {e.code()} - {e.details()}")
            return {
                "success": False,
                "message": e.details(),
                "new_frozen": 0,
                "new_available": 0,
            }

    async def release_funds(
        self,
        user_id: str,
        amount: float,
        currency: str,
        reference_id: str,
    ) -> dict[str, Any]:
        """Разблокирует средства."""
        if not self.stub:
            await self.connect()

        try:
            request = account_pb2.ReleaseRequest(
                user_id=user_id,
                amount=amount,
                currency=currency,
                reference_id=reference_id,
            )

            response = await self.stub.ReleaseFunds(
                request, timeout=5.0, metadata=self._get_metadata()
            )

            return {
                "success": response.success,
                "message": response.message,
                "new_frozen": response.new_frozen,
                "new_available": response.new_available,
            }

        except grpc.aio.AioRpcError as e:
            print(f"   ❌ gRPC Error: {e.code()} - {e.details()}")
            return {
                "success": False,
                "message": e.details(),
                "new_frozen": 0,
                "new_available": 0,
            }


# ==================== TEST CLASS ====================


class FullTestScenario:
    """Полный тестовый сценарий."""

    def __init__(self):
        self.auth_client: AuthServiceClient | None = None
        self.account_client: AccountServiceClient | None = None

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

    async def __aenter__(self):
        self.auth_client = await AuthServiceClient().__aenter__()
        self.account_client = AccountServiceClient()
        await self.account_client.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.auth_client:
            await self.auth_client.__aexit__(exc_type, exc_val, exc_tb)
        if self.account_client:
            await self.account_client.close()

    # ==================== ШАГ 1: РЕГИСТРАЦИЯ ====================

    async def register_user(self) -> bool:
        """Регистрирует нового пользователя."""
        print("\n" + "=" * 60)
        print("STEP 1: Register new user")
        print("=" * 60)

        print(f"\n📝 Registering user:")
        print(f"   Username: {self.test_user['username']}")
        print(f"   Email: {self.test_user['email']}")
        print(f"   First name: {self.test_user['first_name']}")
        print(f"   Last name: {self.test_user['last_name']}")

        result = await self.auth_client.register(**self.test_user)

        if not result["success"]:
            print("\n❌ Registration failed")
            return False

        # Получаем user_id из ответа
        user_data = result["data"]
        self.user_id = str(user_data.get("user_id"))
        print(f"\n   ✅ User ID: {self.user_id}")

        return True

    # ==================== ШАГ 2: ЛОГИН ====================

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

        # 🆕 Устанавливаем токен для gRPC клиента
        self.account_client.set_token(self.access_token)

        print(f"   ✅ Access token: {self.access_token[:30]}...")
        print(f"   ✅ Token set for gRPC client")

        return True

    # ==================== ШАГ 3: ПОПОЛНЕНИЕ БАЛАНСА ====================

    async def deposit_balance(self) -> bool:
        """Пополняет баланс на случайную сумму от 10000 до 50000."""
        print("\n" + "=" * 60)
        print("STEP 3: Deposit balance to account")
        print("=" * 60)

        # Генерируем случайную сумму
        self.deposit_amount = round(random.uniform(10000, 50000), 2)
        currency = "USD"
        idempotency_key = str(uuid.uuid4())
        description = f"Test deposit {datetime.now().isoformat()}"

        print("\n💰 Depositing funds:")
        print(f"   User ID: {self.user_id}")
        print(f"   Amount: ${self.deposit_amount:,.2f}")
        print(f"   Currency: {currency}")
        print(f"   Idempotency Key: {idempotency_key}")
        print(
            f"   🔑 Using token: {self.access_token[:30] if self.access_token else 'None'}..."
        )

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

        print("\n   ✅ Deposit successful!")
        print(f"      Transaction ID: {result['transaction_id']}")
        print(f"      New balance: ${result['new_balance']:,.2f}")

        return True

    # ==================== ПРОВЕРКА РЕЗУЛЬТАТОВ ====================

    async def verify_results(self):
        """Проверяет результаты после всех операций."""
        print("\n" + "=" * 60)
        print("Verifying results")
        print("=" * 60)

        # 1. Проверяем баланс
        print("\n📊 Checking balance:")

        balance = await self.account_client.get_balance(self.user_id, "USD")
        if balance["balances"]:
            for item in balance["balances"]:
                print(
                    f"   {item['currency']}: Available: ${item['available']:,.2f}, "
                    f"Frozen: ${item['frozen']:,.2f}, Total: ${item['total']:,.2f}"
                )

        # 2. Проверяем историю транзакций
        print("\n📜 Checking transaction history:")

        history = await self.account_client.get_transaction_history(
            self.user_id, limit=5, offset=0
        )

        print(f"   Total transactions: {history['total']}")
        print(f"   Showing last {len(history['transactions'])} transactions:")

        for txn in history["transactions"][:5]:
            print(
                f"      [{txn['transaction_type']}] ${txn['amount']:,.2f} "
                f"({txn['currency']}) - {txn['description'][:30]}..."
            )

    # ==================== RUN ====================

    async def run(self):
        """Запускает полный тестовый сценарий."""
        print("\n" + "=" * 60)
        print("🚀 FULL TEST SCENARIO")
        print("=" * 60)
        print("\n📋 Scenario:")
        print("   1. Register new user")
        print("   2. Login user")
        print("   3. Deposit balance (random $10,000 - $50,000)")
        print("   4. Verify results")

        try:
            # Шаг 1: Регистрация
            if not await self.register_user():
                print("\n❌ Test failed at registration step")
                return False

            # Шаг 2: Логин
            if not await self.login_user():
                print("\n❌ Test failed at login step")
                return False

            # Шаг 3: Пополнение баланса
            if not await self.deposit_balance():
                print("\n❌ Test failed at deposit step")
                return False

            # Проверка результатов
            await self.verify_results()

            print("\n" + "=" * 60)
            print("✅ TEST COMPLETED SUCCESSFULLY!")
            print("=" * 60)

            # Итоговый отчет
            print("\n📝 Summary:")
            print(f"   Username: {self.test_user['username']}")
            print(f"   User ID: {self.user_id}")
            print(f"   Deposited: ${self.deposit_amount:,.2f} USD")
            print(f"   Access Token: {self.access_token}")

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


# ==================== ДОПОЛНИТЕЛЬНЫЙ ТЕСТ ====================


class ExtendedTestScenario(FullTestScenario):
    """Расширенный тестовый сценарий с резервированием."""

    async def reserve_and_release(self) -> bool:
        """Тестирует резервирование и разблокировку средств."""
        print("\n" + "=" * 60)
        print("STEP 4: Reserve and release funds")
        print("=" * 60)

        reserve_amount = round(self.deposit_amount * 0.3, 2)
        currency = "USD"
        idempotency_key = str(uuid.uuid4())
        reference_id = str(uuid.uuid4())

        print(f"\n🔒 Reserving funds:")
        print(f"   User ID: {self.user_id}")
        print(f"   Amount: ${reserve_amount:,.2f}")
        print(f"   Currency: {currency}")
        print(
            f"   🔑 Using token: {self.access_token[:30] if self.access_token else 'None'}..."
        )

        # Резервирование
        result = await self.account_client.reserve_funds(
            user_id=self.user_id,
            amount=reserve_amount,
            currency=currency,
            idempotency_key=idempotency_key,
            reference_id=reference_id,
        )

        if not result["success"]:
            print(f"\n❌ Reserve failed: {result.get('message')}")
            return False

        print(f"\n   ✅ Reserve successful!")
        print(f"      New frozen: ${result['new_frozen']:,.2f}")
        print(f"      New available: ${result['new_available']:,.2f}")

        # Проверяем баланс после резервирования
        balance = await self.account_client.get_balance(self.user_id, "USD")
        if balance["balances"]:
            print(f"\n   📊 Balance after reserve:")
            for item in balance["balances"]:
                print(
                    f"      {item['currency']}: Available: ${item['available']:,.2f}, "
                    f"Frozen: ${item['frozen']:,.2f}"
                )

        # Разблокировка
        print(f"\n🔓 Releasing funds:")
        release_result = await self.account_client.release_funds(
            user_id=self.user_id,
            amount=reserve_amount,
            currency=currency,
            reference_id=reference_id,
        )

        if not release_result["success"]:
            print(f"\n❌ Release failed: {release_result.get('message')}")
            return False

        print(f"\n   ✅ Release successful!")
        print(f"      New frozen: ${release_result['new_frozen']:,.2f}")
        print(f"      New available: ${release_result['new_available']:,.2f}")

        return True

    async def run(self):
        """Запускает расширенный тестовый сценарий."""
        print("\n" + "=" * 60)
        print("🚀 EXTENDED TEST SCENARIO")
        print("=" * 60)
        print("\n📋 Scenario:")
        print("   1. Register new user")
        print("   2. Login user")
        print("   3. Deposit balance (random $10,000 - $50,000)")
        print("   4. Reserve funds (30% of balance)")
        print("   5. Release funds")
        print("   6. Verify results")

        try:
            # Шаг 1: Регистрация
            if not await self.register_user():
                print("\n❌ Test failed at registration step")
                return False

            # Шаг 2: Логин
            if not await self.login_user():
                print("\n❌ Test failed at login step")
                return False

            # Шаг 3: Пополнение баланса
            if not await self.deposit_balance():
                print("\n❌ Test failed at deposit step")
                return False

            # Шаг 4: Резервирование и разблокировка
            if not await self.reserve_and_release():
                print("\n❌ Test failed at reserve/release step")
                return False

            # Проверка результатов
            await self.verify_results()

            print("\n" + "=" * 60)
            print("✅ EXTENDED TEST COMPLETED SUCCESSFULLY!")
            print("=" * 60)

            return True

        except Exception as e:
            print(f"\n❌ Test failed: {e}")
            import traceback

            traceback.print_exc()
            return False


# ==================== COMMAND LINE ====================


async def main():
    """Основная функция."""
    import argparse

    parser = argparse.ArgumentParser(
        description="Full test scenario for trading platform"
    )
    parser.add_argument(
        "--auth-url",
        default="http://localhost:8000",
        help="Auth Service URL (default: http://localhost:8000)",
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
        "--extended",
        action="store_true",
        help="Run extended test with reserve/release",
    )

    args = parser.parse_args()

    # Обновляем глобальные настройки
    global AUTH_SERVICE_URL, ACCOUNT_SERVICE_HOST, ACCOUNT_SERVICE_PORT
    AUTH_SERVICE_URL = args.auth_url
    ACCOUNT_SERVICE_HOST = args.account_host
    ACCOUNT_SERVICE_PORT = args.account_port

    # Запускаем тест
    if args.extended:
        async with ExtendedTestScenario() as test:
            await test.run()
    else:
        async with FullTestScenario() as test:
            await test.run()


if __name__ == "__main__":
    asyncio.run(main())
