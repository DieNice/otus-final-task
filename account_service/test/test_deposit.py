# test_deposit.py
import asyncio
import uuid

import grpc
from app.account_grpc import account_pb2, account_pb2_grpc


async def test_deposit():
    """Тест пополнения баланса."""
    channel = grpc.aio.insecure_channel("10.104.21.251:80")
    stub = account_pb2_grpc.AccountServiceStub(channel)

    # 1. Проверяем баланс до пополнения
    balance_req = account_pb2.BalanceRequest(
        user_id="550e8400-e29b-41d4-a716-446655440000", currency="USD"
    )
    balance_resp = await stub.GetBalance(balance_req)
    print(f"✅ Balance before: {balance_resp}")

    # 2. Пополняем баланс
    deposit_req = account_pb2.DepositRequest(
        user_id="550e8400-e29b-41d4-a716-446655440000",
        amount=10000.0,
        currency="USD",
        idempotency_key=f"deposit-{uuid.uuid4()}",
        reference_id="payment-12345",
        description="Test deposit",
    )

    try:
        deposit_resp = await stub.Deposit(deposit_req, timeout=600.0)
        print(f"✅ Deposit response: {deposit_resp}")

        if deposit_resp.success:
            print(f"   New balance: {deposit_resp.new_balance}")
            print(f"   Transaction ID: {deposit_resp.transaction_id}")
    except grpc.aio.AioRpcError as e:
        print(f"❌ Error: {e.code()} - {e.details()}")

    # 3. Проверяем баланс после пополнения
    balance_resp = await stub.GetBalance(balance_req)
    print(f"✅ Balance after: {balance_resp}")

    # 4. Проверяем историю транзакций
    history_req = account_pb2.TransactionHistoryRequest(
        user_id="550e8400-e29b-41d4-a716-446655440000",
        currency="USD",
        limit=10,
        offset=0,
    )
    history_resp = await stub.GetTransactionHistory(history_req)
    print(f"✅ Transactions: {history_resp}")
    for tx in history_resp.transactions:
        print(f"   {tx.transaction_type}: {tx.amount} {tx.currency} - {tx.description}")


async def test_withdraw():
    """Тест вывода средств."""
    channel = grpc.aio.insecure_channel("10.104.21.251:80")
    stub = account_pb2_grpc.AccountServiceStub(channel)

    # Выводим 500 USD
    withdraw_req = account_pb2.WithdrawRequest(
        user_id="550e8400-e29b-41d4-a716-446655440000",
        amount=500.0,
        currency="USD",
        idempotency_key=f"withdraw-{uuid.uuid4()}",
        reference_id="withdraw-12345",
        description="Test withdraw",
    )

    try:
        withdraw_resp = await stub.Withdraw(withdraw_req, timeout=5.0)
        print(f"✅ Withdraw response: {withdraw_resp}")

        if withdraw_resp.success:
            print(f"   New balance: {withdraw_resp.new_balance}")
            print(f"   Transaction ID: {withdraw_resp.transaction_id}")
    except grpc.aio.AioRpcError as e:
        print(f"❌ Error: {e.code()} - {e.details()}")


async def main():
    await test_deposit()
    print("\n" + "=" * 60 + "\n")
    await test_withdraw()


if __name__ == "__main__":
    asyncio.run(main())
