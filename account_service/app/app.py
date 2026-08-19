from concurrent import futures
from datetime import datetime

import grpc
from google.protobuf import timestamp_pb2
from loguru import logger

from app.account_grpc import account_pb2, account_pb2_grpc
from app.config import config
from app.db import async_session
from app.interceptors import AuthInterceptor
from app.services.account_service import AccountService


class AccountServiceServicer(account_pb2_grpc.AccountServiceServicer):
    """Реализация gRPC сервиса Account Service."""

    async def ReserveFunds(self, request, context):
        """Резервирование средств."""
        try:
            async with async_session() as db:
                service = AccountService(db)
                result = await service.reserve_funds(
                    user_id=request.user_id,
                    amount=request.amount,
                    currency=request.currency,
                    idempotency_key=request.idempotency_key,
                    reference_id=request.reference_id,
                )

                return account_pb2.ReserveResponse(
                    success=result["success"],
                    message=result["message"],
                    new_frozen=result["new_frozen"],
                    new_available=result["new_available"],
                )

        except ValueError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        except Exception as e:
            logger.error(f"ReserveFunds error: {e}", exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def ReleaseFunds(self, request, context):
        """Разблокировка средств."""
        try:
            async with async_session() as db:
                service = AccountService(db)
                result = await service.release_funds(
                    user_id=request.user_id,
                    amount=request.amount,
                    currency=request.currency,
                    reference_id=request.reference_id,
                )

                return account_pb2.ReleaseResponse(
                    success=result["success"],
                    message=result["message"],
                    new_frozen=result["new_frozen"],
                    new_available=result["new_available"],
                )

        except Exception as e:
            logger.error(f"ReleaseFunds error: {e}", exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def FinalizeTrade(self, request, context):
        """Финализация сделки."""
        try:
            async with async_session() as db:
                service = AccountService(db)
                result = await service.finalize_trade(
                    buyer_id=request.buyer_id,
                    seller_id=request.seller_id,
                    symbol=request.symbol,
                    price=request.price,
                    quantity=request.quantity,
                    trade_id=request.trade_id,
                )

                return account_pb2.FinalizeResponse(
                    success=result["success"],
                    message=result["message"],
                    buyer_new_balance=result["buyer_new_balance"],
                    seller_new_balance=result["seller_new_balance"],
                )

        except Exception as e:
            logger.error(f"FinalizeTrade error: {e}", exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def GetBalance(self, request, context):
        """Получение баланса пользователя."""
        try:
            async with async_session() as db:
                service = AccountService(db)
                result = await service.get_balance(
                    user_id=request.user_id,
                    currency=request.currency if request.HasField("currency") else None,
                )

                balances = []
                for item in result["balances"]:
                    balances.append(
                        account_pb2.BalanceItem(
                            currency=item["currency"],
                            available=item["available"],
                            frozen=item["frozen"],
                            total=item["total"],
                        )
                    )

                return account_pb2.BalanceResponse(
                    user_id=result["user_id"], balances=balances
                )

        except Exception as e:
            logger.error(f"GetBalance error: {e}", exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def GetBalancesBatch(self, request, context):
        """Получение балансов нескольких пользователей."""
        try:
            async with async_session() as db:
                service = AccountService(db)
                users = []
                for user_id in request.user_ids:
                    result = await service.get_balance(
                        user_id=user_id, currency=request.currency
                    )
                    balances = []
                    for item in result["balances"]:
                        balances.append(
                            account_pb2.BalanceItem(
                                currency=item["currency"],
                                available=item["available"],
                                frozen=item["frozen"],
                                total=item["total"],
                            )
                        )
                    users.append(
                        account_pb2.BalanceResponse(
                            user_id=result["user_id"], balances=balances
                        )
                    )

                return account_pb2.BalancesBatchResponse(users=users)

        except Exception as e:
            logger.error(f"GetBalancesBatch error: {e}", exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    # ==================== DEPOSIT ====================

    async def Deposit(self, request, context):
        """Пополнение баланса пользователя."""
        try:
            async with async_session() as db:
                service = AccountService(db)
                result = await service.deposit(
                    user_id=request.user_id,
                    amount=request.amount,
                    currency=request.currency,
                    idempotency_key=request.idempotency_key,
                    reference_id=request.reference_id,
                    description=request.description,
                )

                return account_pb2.DepositResponse(
                    success=result["success"],
                    message=result["message"],
                    new_balance=result["new_balance"],
                    transaction_id=result["transaction_id"],
                )

        except ValueError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        except Exception as e:
            logger.error(f"Deposit error: {e}", exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    # ==================== WITHDRAW ====================

    async def Withdraw(self, request, context):
        """Вывод средств пользователя."""
        try:
            async with async_session() as db:
                service = AccountService(db)
                result = await service.withdraw(
                    user_id=request.user_id,
                    amount=request.amount,
                    currency=request.currency,
                    idempotency_key=request.idempotency_key,
                    reference_id=request.reference_id,
                    description=request.description,
                )

                return account_pb2.WithdrawResponse(
                    success=result["success"],
                    message=result["message"],
                    new_balance=result["new_balance"],
                    transaction_id=result["transaction_id"],
                )

        except ValueError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        except Exception as e:
            logger.error(f"Withdraw error: {e}", exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    # ==================== TRANSACTION HISTORY ====================

    async def GetTransactionHistory(self, request, context):
        """Получение истории транзакций пользователя."""
        try:
            async with async_session() as db:
                service = AccountService(db)

                from_date = None
                to_date = None
                if request.HasField("from_date"):
                    from_date = request.from_date.ToDatetime()
                if request.HasField("to_date"):
                    to_date = request.to_date.ToDatetime()

                result = await service.get_transaction_history(
                    user_id=request.user_id,
                    currency=request.currency if request.HasField("currency") else None,
                    transaction_type=request.transaction_type
                    if request.HasField("transaction_type")
                    else None,
                    from_date=from_date,
                    to_date=to_date,
                    limit=request.limit if request.limit > 0 else 100,
                    offset=max(request.offset, 0),
                )

                items = []
                for tx in result["transactions"]:
                    ts = timestamp_pb2.Timestamp()
                    ts.FromDatetime(tx["created_at"])

                    item = account_pb2.TransactionItem(
                        transaction_id=tx["transaction_id"],
                        transaction_type=tx["transaction_type"],
                        amount=tx["amount"],
                        currency=tx["currency"],
                        reference_id=tx["reference_id"] or "",
                        description=tx["description"] or "",
                        created_at=ts,
                        balance_after=tx["balance_after"] or 0,
                    )
                    items.append(item)

                return account_pb2.TransactionHistoryResponse(
                    transactions=items,
                    total=result["total"],
                    limit=result["limit"],
                    offset=result["offset"],
                )

        except Exception as e:
            logger.error(f"GetTransactionHistory error: {e}", exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")

    async def HealthCheck(self, request, context):
        """Проверка здоровья сервиса."""
        return account_pb2.HealthResponse(
            healthy=True,
            status="SERVING",
            version=config.version,
            timestamp=datetime.utcnow().isoformat(),
        )


async def serve() -> None:
    """Запуск gRPC сервера."""
    # Настраиваем сервер с интерсепторами
    interceptors = [
        # AuthInterceptor()
    ]

    server = grpc.aio.server(
        futures.ThreadPoolExecutor(max_workers=10), interceptors=interceptors
    )

    account_pb2_grpc.add_AccountServiceServicer_to_server(
        AccountServiceServicer(), server
    )

    listen_addr = f"[::]:{config.grpc_port}"
    server.add_insecure_port(listen_addr)
    logger.info(f"gRPC server started on {listen_addr}")

    await server.start()

    try:
        await server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        await server.stop(5)
        logger.info("Shutdown complete")
