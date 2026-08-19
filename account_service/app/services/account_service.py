from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from app.models import Account, IdempotencyKey, Transaction
from app.providers.redis_client import redis_client
from loguru import logger
from sqlalchemy import and_, desc, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


class AccountService:
    """Бизнес-логика для работы со счетами и транзакциями."""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def reserve_funds(
        self,
        user_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        reference_id: str,
    ) -> dict[str, Any]:
        """
        Зарезервировать средства.

        Returns:
            {
                "success": bool,
                "message": str,
                "new_frozen": Decimal,
                "new_available": Decimal
            }
        """
        try:
            # Проверяем идемпотентность
            if idempotency_key:
                existing = await self._check_idempotency(idempotency_key)
                if existing:
                    return {
                        "success": True,
                        "message": "Already processed",
                        "new_frozen": Decimal(0),
                        "new_available": Decimal(0),
                    }

            amount_dec = Decimal(str(amount))

            # Блокируем строку FOR UPDATE
            stmt = (
                select(Account)
                .where(
                    and_(Account.user_id == UUID(user_id), Account.currency == currency)
                )
                .with_for_update()
            )
            result = await self.db.execute(stmt)
            account = result.scalar_one_or_none()

            if not account:
                # Создаем счет, если его нет
                account = Account(
                    user_id=UUID(user_id),
                    currency=currency,
                    balance=Decimal(0),
                    frozen=Decimal(0),
                )
                self.db.add(account)
                await self.db.flush()

            # Проверяем достаточно ли средств
            available = account.balance - account.frozen
            if available < amount_dec:
                return {
                    "success": False,
                    "message": f"Insufficient funds. Available: {available}, Required: {amount_dec}",
                    "new_frozen": float(account.frozen),
                    "new_available": float(available),
                }

            # Резервируем
            account.frozen += amount_dec
            account.version += 1

            # Сохраняем транзакцию
            transaction = Transaction(
                user_id=UUID(user_id),
                transaction_type="RESERVE",
                amount=amount_dec,
                currency=currency,
                reference_id=reference_id,
                idempotency_key=idempotency_key,
                metadata=f'{{"reference": "{reference_id}"}}',
            )
            self.db.add(transaction)

            # Сохраняем идемпотентность
            if idempotency_key:
                idempotent = IdempotencyKey(
                    key=idempotency_key,
                    reference_id=reference_id,
                    expires_at=datetime.utcnow() + timedelta(seconds=86400),
                )
                self.db.add(idempotent)

            await self.db.commit()

            # Инвалидируем кеш
            await redis_client.invalidate_balance_cache(user_id, currency)

            logger.info(
                "Funds reserved",
                user_id=user_id,
                amount=float(amount_dec),
                currency=currency,
                new_frozen=float(account.frozen),
                reference_id=reference_id,
            )

            return {
                "success": True,
                "message": "Funds reserved successfully",
                "new_frozen": float(account.frozen),
                "new_available": float(account.balance - account.frozen),
            }

        except IntegrityError as e:
            await self.db.rollback()
            logger.error(f"Integrity error: {e}")
            return {
                "success": False,
                "message": f"Duplicate transaction: {str(e)}",
                "new_frozen": 0,
                "new_available": 0,
            }
        except Exception as e:
            await self.db.rollback()
            logger.error(f"Error reserving funds: {e}", exc_info=True)
            raise

    async def release_funds(
        self, user_id: str, amount: float, currency: str, reference_id: str
    ) -> dict[str, Any]:
        """Разморозить средства."""
        try:
            amount_dec = Decimal(str(amount))

            stmt = (
                select(Account)
                .where(
                    and_(Account.user_id == UUID(user_id), Account.currency == currency)
                )
                .with_for_update()
            )
            result = await self.db.execute(stmt)
            account = result.scalar_one_or_none()

            if not account:
                return {
                    "success": False,
                    "message": "Account not found",
                    "new_frozen": 0,
                    "new_available": 0,
                }

            if account.frozen < amount_dec:
                return {
                    "success": False,
                    "message": f"Cannot release {amount_dec}, frozen: {account.frozen}",
                    "new_frozen": float(account.frozen),
                    "new_available": float(account.balance - account.frozen),
                }

            # Размораживаем
            account.frozen -= amount_dec
            account.version += 1

            # Транзакция
            transaction = Transaction(
                user_id=UUID(user_id),
                transaction_type="RELEASE",
                amount=amount_dec,
                currency=currency,
                reference_id=reference_id,
                metadata=f'{{"reference": "{reference_id}"}}',
            )
            self.db.add(transaction)

            await self.db.commit()

            # Инвалидируем кеш
            await redis_client.invalidate_balance_cache(user_id, currency)

            logger.info(
                "Funds released",
                user_id=user_id,
                amount=float(amount_dec),
                currency=currency,
                reference_id=reference_id,
            )

            return {
                "success": True,
                "message": "Funds released successfully",
                "new_frozen": float(account.frozen),
                "new_available": float(account.balance - account.frozen),
            }

        except Exception as e:
            await self.db.rollback()
            logger.error(f"Error releasing funds: {e}", exc_info=True)
            raise

    async def finalize_trade(
        self,
        buyer_id: str,
        seller_id: str,
        symbol: str,
        price: float,
        quantity: float,
        trade_id: str,
    ) -> dict[str, Any]:
        """
        Финализировать сделку.
        Покупатель: списываем USD, зачисляем актив.
        Продавец: списываем актив, зачисляем USD.
        """
        try:
            price_dec = Decimal(str(price))
            quantity_dec = Decimal(str(quantity))
            total = price_dec * quantity_dec

            # Блокируем всех участников в одном порядке (для избежания deadlock)
            # 1. Покупатель: списываем USD
            buyer_usd = await self._get_account(buyer_id, "USD", lock=True)

            logger.info(buyer_usd)
            if buyer_usd:
                # Проверяем достаточно ли средств (с учётом заморозки)
                available_usd = buyer_usd.balance - buyer_usd.frozen
                if available_usd < total:
                    error_msg = (
                        f"Buyer {buyer_id} has insufficient USD. "
                        f"Available: {available_usd}, Required: {total}"
                    )
                    logger.error(error_msg)
                    return {
                        "success": False,
                        "message": error_msg,
                        "buyer_new_balance": float(available_usd),
                        "seller_new_balance": 0,
                    }
                buyer_usd.balance -= total
                if buyer_usd.frozen >= total:
                    buyer_usd.frozen -= total
                else:
                    buyer_usd.frozen = Decimal(0)
                logger.warning(
                    "Buyer frozen amount less than trade total",
                    buyer_id=buyer_id,
                    frozen=float(buyer_usd.frozen),
                    total=float(total),
                )

                buyer_usd.version += 1
            else:
                return {
                    "success": False,
                    "message": f"Buyer {buyer_id} has no USD account",
                    "buyer_new_balance": 0,
                    "seller_new_balance": 0,
                }

            # 2. Покупатель: зачисляем актив
            buyer_asset = await self._get_or_create_account(buyer_id, symbol, lock=True)
            buyer_asset.balance += quantity_dec
            buyer_asset.version += 1

            # 3. Продавец: списываем актив
            seller_asset = await self._get_account(seller_id, symbol, lock=True)
            if not seller_asset or seller_asset.balance < quantity_dec:
                return {
                    "success": False,
                    "message": f"Seller {seller_id} has insufficient {symbol}",
                    "buyer_new_balance": 0,
                    "seller_new_balance": 0,
                }
            seller_asset.balance -= quantity_dec
            seller_asset.version += 1

            # 4. Продавец: зачисляем USD
            seller_usd = await self._get_or_create_account(seller_id, "USD", lock=True)
            seller_usd.balance += total
            seller_usd.version += 1

            # 5. Транзакции
            # Покупатель: TRADE_BUY
            tx_buy = Transaction(
                user_id=UUID(buyer_id),
                transaction_type="TRADE_BUY",
                amount=total,
                currency="USD",
                reference_id=trade_id,
                metadata=f'{{"symbol": "{symbol}", "quantity": {quantity}, "price": {price}}}',
            )
            self.db.add(tx_buy)

            # Продавец: TRADE_SELL
            tx_sell = Transaction(
                user_id=UUID(seller_id),
                transaction_type="TRADE_SELL",
                amount=total,
                currency="USD",
                reference_id=trade_id,
                metadata=f'{{"symbol": "{symbol}", "quantity": {quantity}, "price": {price}}}',
            )
            self.db.add(tx_sell)

            await self.db.commit()

            # Инвалидируем кеш
            await redis_client.invalidate_balance_cache(buyer_id)
            await redis_client.invalidate_balance_cache(seller_id)

            logger.info(
                "Trade finalized",
                trade_id=trade_id,
                symbol=symbol,
                quantity=quantity_dec,
                price=price_dec,
                buyer_id=buyer_id,
                seller_id=seller_id,
            )

            return {
                "success": True,
                "message": "Trade finalized successfully",
                "buyer_new_balance": buyer_usd.balance - buyer_usd.frozen,
                "seller_new_balance": seller_usd.balance - seller_usd.frozen,
            }

        except Exception as e:
            await self.db.rollback()
            logger.error(f"Error finalizing trade: {e}", exc_info=True)
            raise

    async def get_balance(
        self, user_id: str, currency: str | None = None
    ) -> dict[str, Any]:
        """Получить баланс пользователя."""
        try:
            # Пробуем взять из кеша
            if currency:
                cached = await redis_client.get_balance_cache(user_id, currency)
                if cached:
                    return {"user_id": user_id, "balances": [cached]}

            # Идем в БД
            stmt = select(Account).where(Account.user_id == UUID(user_id))
            if currency:
                stmt = stmt.where(Account.currency == currency)
            result = await self.db.execute(stmt)
            accounts = result.scalars().all()

            balances = []
            for acc in accounts:
                data = {
                    "currency": acc.currency,
                    "available": float(acc.balance - acc.frozen),
                    "frozen": float(acc.frozen),
                    "total": float(acc.balance),
                }
                balances.append(data)

                # Кешируем
                await redis_client.set_balance_cache(user_id, acc.currency, data)

            return {"user_id": user_id, "balances": balances}

        except Exception as e:
            logger.error(f"Error getting balance: {e}", exc_info=True)
            raise

    async def _get_or_create_account(
        self, user_id: str, currency: str, lock: bool = True
    ) -> Account:
        """
        Получает аккаунт пользователя по валюте/активу.
        Если аккаунт не существует — создаёт его.
        """
        account = await self._get_account(user_id, currency, lock=lock)

        if account is None:
            account = Account(
                user_id=UUID(user_id),
                currency=currency,
                balance=Decimal(0),
                frozen=Decimal(0),
            )
            self.db.add(account)
            await self.db.flush()
            logger.info(f"Created {currency} account for user {user_id}")

        return account

    async def _get_account(
        self, user_id: str, currency: str, lock: bool = False
    ) -> Account | None:
        """Получить счет с опциональной блокировкой."""
        stmt = select(Account).where(
            and_(Account.user_id == UUID(user_id), Account.currency == currency)
        )
        if lock:
            stmt = stmt.with_for_update()
        result = await self.db.execute(stmt)
        return result.scalar_one_or_none()

    async def _check_idempotency(self, key: str) -> str | None:
        """Проверяет, не был ли уже обработан ключ идемпотентности."""
        # Сначала проверяем Redis
        cached = await redis_client.get_idempotency_key(key)
        if cached:
            return cached

        # Потом БД
        stmt = select(IdempotencyKey).where(
            and_(
                IdempotencyKey.key == key, IdempotencyKey.expires_at > datetime.utcnow()
            )
        )
        result = await self.db.execute(stmt)
        record = result.scalar_one_or_none()
        if record:
            return record.reference_id
        return None

    async def deposit(
        self,
        user_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        reference_id: str | None = None,
        description: str | None = None,
    ) -> dict[str, Any]:
        """
        Пополнение баланса пользователя.

        Args:
            user_id: ID пользователя
            amount: Сумма пополнения
            currency: Валюта
            idempotency_key: Ключ идемпотентности
            reference_id: ID внешнего платежа
            description: Описание пополнения

        Returns:
            {
                "success": bool,
                "message": str,
                "new_balance": float,
                "transaction_id": str
            }
        """
        try:
            # 1. Проверка идемпотентности
            if idempotency_key:
                existing = await self._check_idempotency(idempotency_key)
                if existing:
                    # Возвращаем существующую транзакцию
                    return {
                        "success": True,
                        "message": "Already processed",
                        "new_balance": 0,
                        "transaction_id": existing,
                    }

            amount_dec = Decimal(str(amount))

            if amount_dec <= 0:
                return {
                    "success": False,
                    "message": "Amount must be greater than 0",
                    "new_balance": 0,
                    "transaction_id": "",
                }

            # 2. Блокируем строку FOR UPDATE
            stmt = (
                select(Account)
                .where(
                    and_(Account.user_id == UUID(user_id), Account.currency == currency)
                )
                .with_for_update()
            )
            result = await self.db.execute(stmt)
            account = result.scalar_one_or_none()

            # 3. Создаем счет, если его нет
            if not account:
                account = Account(
                    user_id=UUID(user_id),
                    currency=currency,
                    balance=Decimal(0),
                    frozen=Decimal(0),
                )
                self.db.add(account)
                await self.db.flush()

            # 4. Пополняем баланс
            account.balance += amount_dec
            account.version += 1

            # 5. Сохраняем транзакцию
            transaction_id = str(uuid4())
            transaction = Transaction(
                id=UUID(transaction_id),
                user_id=UUID(user_id),
                transaction_type="DEPOSIT",
                amount=amount_dec,
                currency=currency,
                balance_after=account.balance,
                reference_id=reference_id or transaction_id,
                idempotency_key=idempotency_key,
                description=description or f"Deposit {amount} {currency}",
                metadata=f'{{"reference": "{reference_id}", "type": "deposit"}}',
            )
            self.db.add(transaction)

            # 6. Сохраняем идемпотентность
            if idempotency_key:
                idempotent = IdempotencyKey(
                    key=idempotency_key,
                    reference_id=transaction_id,
                    expires_at=datetime.utcnow() + timedelta(seconds=86400),
                )
                self.db.add(idempotent)

            await self.db.commit()

            # 7. Инвалидируем кеш
            await redis_client.invalidate_balance_cache(user_id, currency)

            logger.info(
                "Deposit successful",
                user_id=user_id,
                amount=float(amount_dec),
                currency=currency,
                transaction_id=transaction_id,
                new_balance=float(account.balance),
            )

            return {
                "success": True,
                "message": "Deposit completed successfully",
                "new_balance": float(account.balance),
                "transaction_id": transaction_id,
            }

        except IntegrityError as e:
            await self.db.rollback()
            logger.error(f"Integrity error during deposit: {e}")
            return {
                "success": False,
                "message": f"Duplicate transaction: {str(e)}",
                "new_balance": 0,
                "transaction_id": "",
            }
        except Exception as e:
            await self.db.rollback()
            logger.error(f"Error during deposit: {e}", exc_info=True)
            raise

    # ==================== ВЫВОД СРЕДСТВ ====================

    async def withdraw(
        self,
        user_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        reference_id: str | None = None,
        description: str | None = None,
    ) -> dict[str, Any]:
        """
        Вывод средств пользователя.

        Args:
            user_id: ID пользователя
            amount: Сумма вывода
            currency: Валюта
            idempotency_key: Ключ идемпотентности
            reference_id: ID внешней транзакции
            description: Описание вывода

        Returns:
            {
                "success": bool,
                "message": str,
                "new_balance": float,
                "transaction_id": str
            }
        """
        try:
            # 1. Проверка идемпотентности
            if idempotency_key:
                existing = await self._check_idempotency(idempotency_key)
                if existing:
                    return {
                        "success": True,
                        "message": "Already processed",
                        "new_balance": 0,
                        "transaction_id": existing,
                    }

            amount_dec = Decimal(str(amount))

            if amount_dec <= 0:
                return {
                    "success": False,
                    "message": "Amount must be greater than 0",
                    "new_balance": 0,
                    "transaction_id": "",
                }

            # 2. Блокируем строку FOR UPDATE
            stmt = (
                select(Account)
                .where(
                    and_(Account.user_id == UUID(user_id), Account.currency == currency)
                )
                .with_for_update()
            )
            result = await self.db.execute(stmt)
            account = result.scalar_one_or_none()

            if not account:
                return {
                    "success": False,
                    "message": f"Account for {currency} not found",
                    "new_balance": 0,
                    "transaction_id": "",
                }

            # 3. Проверяем доступный баланс (не замороженный)
            available = account.balance - account.frozen
            if available < amount_dec:
                return {
                    "success": False,
                    "message": f"Insufficient funds. Available: {available}, Required: {amount_dec}",
                    "new_balance": float(available),
                    "transaction_id": "",
                }

            # 4. Списываем баланс
            account.balance -= amount_dec
            account.version += 1

            # 5. Сохраняем транзакцию
            transaction_id = str(uuid4())
            transaction = Transaction(
                id=UUID(transaction_id),
                user_id=UUID(user_id),
                transaction_type="WITHDRAW",
                amount=amount_dec,
                currency=currency,
                balance_after=account.balance,
                reference_id=reference_id or transaction_id,
                idempotency_key=idempotency_key,
                description=description or f"Withdraw {amount} {currency}",
                metadata=f'{{"reference": "{reference_id}", "type": "withdraw"}}',
            )
            self.db.add(transaction)

            # 6. Сохраняем идемпотентность
            if idempotency_key:
                idempotent = IdempotencyKey(
                    key=idempotency_key,
                    reference_id=transaction_id,
                    expires_at=datetime.utcnow() + timedelta(seconds=86400),
                )
                self.db.add(idempotent)

            await self.db.commit()

            # 7. Инвалидируем кеш
            await redis_client.invalidate_balance_cache(user_id, currency)

            logger.info(
                "Withdraw successful",
                user_id=user_id,
                amount=float(amount_dec),
                currency=currency,
                transaction_id=transaction_id,
                new_balance=float(account.balance),
            )

            return {
                "success": True,
                "message": "Withdraw completed successfully",
                "new_balance": float(account.balance),
                "transaction_id": transaction_id,
            }

        except Exception as e:
            await self.db.rollback()
            logger.error(f"Error during withdraw: {e}", exc_info=True)
            raise

    # ==================== ИСТОРИЯ ТРАНЗАКЦИЙ ====================

    async def get_transaction_history(
        self,
        user_id: str,
        currency: str | None = None,
        transaction_type: str | None = None,
        from_date: datetime | None = None,
        to_date: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        """
        Получение истории транзакций пользователя.

        Returns:
            {
                "transactions": [...],
                "total": int,
                "limit": int,
                "offset": int
            }
        """
        try:
            # Строим запрос
            query = select(Transaction).where(Transaction.user_id == UUID(user_id))
            count_query = (
                select(func.count())
                .select_from(Transaction)
                .where(Transaction.user_id == UUID(user_id))
            )

            # Фильтры
            if currency:
                query = query.where(Transaction.currency == currency)
                count_query = count_query.where(Transaction.currency == currency)

            if transaction_type:
                query = query.where(Transaction.transaction_type == transaction_type)
                count_query = count_query.where(
                    Transaction.transaction_type == transaction_type
                )

            if from_date:
                query = query.where(Transaction.created_at >= from_date)
                count_query = count_query.where(Transaction.created_at >= from_date)

            if to_date:
                query = query.where(Transaction.created_at <= to_date)
                count_query = count_query.where(Transaction.created_at <= to_date)

            # Получаем общее количество
            total_result = await self.db.execute(count_query)
            total = total_result.scalar()

            # Получаем транзакции
            query = (
                query.order_by(desc(Transaction.created_at)).limit(limit).offset(offset)
            )
            result = await self.db.execute(query)
            transactions = result.scalars().all()

            # Форматируем ответ
            items = []
            for tx in transactions:
                items.append(
                    {
                        "transaction_id": str(tx.id),
                        "transaction_type": tx.transaction_type,
                        "amount": float(tx.amount),
                        "currency": tx.currency,
                        "reference_id": tx.reference_id,
                        "description": tx.description or "",
                        "created_at": tx.created_at,
                        "balance_after": float(tx.balance_after)
                        if tx.balance_after is not None
                        else None,
                    }
                )

            return {
                "transactions": items,
                "total": total,
                "limit": limit,
                "offset": offset,
            }

        except Exception as e:
            logger.error(f"Error getting transaction history: {e}", exc_info=True)
            raise
