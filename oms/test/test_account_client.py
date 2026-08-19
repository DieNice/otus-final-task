import asyncio

from app.providers.account_client import account_client

# ==================== ДЛЯ БЫСТРОГО ТЕСТИРОВАНИЯ ====================


async def test_account_client():
    """Тестирует подключение к Account Service."""
    try:
        # Проверяем подключение
        await account_client.connect()

        # Проверяем баланс
        balance = await account_client.get_balance("550e8400-e29b-41d4-a716-446655440000")
        print(f"Balance: {balance}")

        # Проверяем резервирование
        result = await account_client.reserve_funds(
            user_id="550e8400-e29b-41d4-a716-446655440000",
            amount=100.0,
            currency="USD",
            idempotency_key="test-key-123",
            reference_id="order-123",
        )
        print(f"Reserve result: {result}")

        # Проверяем разблокировку
        result = await account_client.release_funds(
            user_id="550e8400-e29b-41d4-a716-446655440000",
            amount=100.0,
            currency="USD",
            reference_id="order-123",
        )
        print(f"Release result: {result}")

    except Exception as e:
        print(f"Error: {e}")
    finally:
        await account_client.disconnect()


if __name__ == "__main__":
    asyncio.run(test_account_client())
