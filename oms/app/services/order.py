from datetime import datetime
from decimal import Decimal
from uuid import UUID, uuid4

from app.models import Order, OrderAudit, Outbox
from app.providers.account_client import account_client
from app.providers.kafka_producer import (
    publish_order_cancelled,
    publish_order_created,
)
from app.providers.redis_client import get_idempotency_key, set_idempotency_key
from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession


class OrderService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def create_order(
        self,
        user_id: str,
        symbol: str,
        side: str,
        order_type: str,
        price: float,
        idempotency_key: str,
        quantity: float = 1.0,
    ) -> Order:
        """Создание заявки (бизнес-логика)."""
        # Проверка идемпотентности
        if idempotency_key:
            existing_order_id = await get_idempotency_key(idempotency_key)
            if existing_order_id:
                stmt = select(Order).where(Order.id == UUID(existing_order_id))
                result = await self.db.execute(stmt)
                return result.scalar_one()

        # Расчет суммы (для LIMIT ордеров)
        if order_type == "LIMIT" and price:
            amount = Decimal(str(price)) * Decimal(str(quantity))
        else:
            amount = Decimal(0)

        if order_type == "LIMIT" and amount > 0:
            if side == "BUY":
                # ✅ Покупатель: резервируем USD (деньги)
                currency = "USD"
                reserve_amount = float(amount)
            else:  # side == "SELL"
                # ✅ Продавец: резервируем акции (symbol)
                currency = symbol
                reserve_amount = float(quantity)

            reserved = await account_client.reserve_funds(
                user_id=user_id,
                amount=reserve_amount,
                currency=currency,
                idempotency_key=idempotency_key or str(uuid4()),
            )
            if not reserved["success"]:
                raise ValueError("Insufficient funds or reservation failed")

        # Сохраняем заявку
        order = Order(
            user_id=UUID(user_id),
            symbol=symbol,
            side=side,
            order_type=order_type,
            price=Decimal(str(price)) if price else None,
            quantity=Decimal(str(quantity)),
            status="PENDING",
            idempotency_key=UUID(idempotency_key) if idempotency_key else UUID(uuid4()),
        )
        self.db.add(order)
        await self.db.flush()

        # Аудит
        audit = OrderAudit(
            order_id=order.id,
            user_id=UUID(user_id),
            action="CREATED",
            new_status="PENDING",
            metadata={"symbol": symbol, "side": side, "quantity": str(quantity)},
        )
        self.db.add(audit)

        # Outbox событие
        outbox = Outbox(
            event_type="order.created",
            payload={
                "order_id": str(order.id),
                "user_id": user_id,
                "symbol": symbol,
                "side": side,
                "order_type": order_type,
                "price": str(price) if price else None,
                "quantity": str(quantity),
                "timestamp": datetime.utcnow().isoformat(),
            },
        )
        self.db.add(outbox)

        await self.db.commit()
        await self.db.refresh(order)

        # Сохраняем идемпотентность
        if idempotency_key:
            await set_idempotency_key(idempotency_key, str(order.id))

        # Публикуем в Kafka (ускоритель, Outbox - надежность)
        try:
            await publish_order_created(
                {
                    "order_id": str(order.id),
                    "user_id": user_id,
                    "symbol": symbol,
                    "side": side,
                    "order_type": order_type,
                    "price": str(price) if price else None,
                    "quantity": str(quantity),
                    "timestamp": datetime.utcnow().isoformat(),
                }
            )
        except Exception as e:
            logger.warning("Kafka publish failed, outbox will retry", error=str(e))

        logger.info("Order created", order_id=str(order.id), user_id=user_id)
        return order

    async def cancel_order(self, order_id: str, user_id: str) -> Order:
        """Отмена заявки."""
        stmt = select(Order).where(Order.id == UUID(order_id))
        result = await self.db.execute(stmt)
        order = result.scalar_one_or_none()

        if not order:
            raise ValueError("Order not found")

        if str(order.user_id) != user_id:
            raise PermissionError("You are not the owner of this order")

        if order.status not in ("PENDING", "PARTIALLY_FILLED"):
            raise ValueError(f"Cannot cancel order with status {order.status}")

        if order.order_type == "LIMIT" and order.price:
            remaining_quantity = order.quantity - order.filled_quantity

            if remaining_quantity > 0:
                if order.side == "BUY":
                    # ✅ Покупатель: размораживаем USD (деньги)
                    amount = order.price * remaining_quantity
                    currency = "USD"
                    release_amount = float(amount)
                else:  # side == "SELL"
                    # ✅ Продавец: размораживаем акции (symbol)
                    currency = order.symbol
                    release_amount = float(remaining_quantity)

                released = await account_client.release_funds(
                    user_id=user_id,
                    amount=release_amount,
                    currency=currency,
                )
                if not released["success"]:
                    raise ValueError(
                        f"Failed to release {currency}: {released['message']}"
                    )

        order.status = "CANCELLED"
        self.db.add(order)

        # Аудит
        audit = OrderAudit(
            order_id=order.id,
            user_id=UUID(user_id),
            action="CANCELLED",
            old_status="PENDING",
            new_status="CANCELLED",
        )
        self.db.add(audit)

        # Outbox
        outbox = Outbox(
            event_type="order.cancelled",
            payload={
                "order_id": str(order.id),
                "user_id": user_id,
                "symbol": order.symbol,
                "reason": "User cancelled",
                "timestamp": datetime.utcnow().isoformat(),
            },
        )
        self.db.add(outbox)

        await self.db.commit()
        await self.db.refresh(order)

        # Публикуем в Kafka
        try:
            await publish_order_cancelled(
                {
                    "order_id": str(order.id),
                    "user_id": user_id,
                    "symbol": order.symbol,
                    "reason": "User cancelled",
                    "timestamp": datetime.utcnow().isoformat(),
                }
            )
        except Exception as e:
            logger.warning("Kafka publish failed, outbox will retry", error=str(e))

        logger.info("Order cancelled", order_id=str(order.id), user_id=user_id)
        return order

    async def update_status(
        self, order_id: str, status: str, filled_quantity: float
    ) -> None:
        """Обновление статуса (для Execution Service)."""
        stmt = select(Order).where(Order.id == UUID(order_id))
        result = await self.db.execute(stmt)
        order = result.scalar_one_or_none()

        if not order:
            raise ValueError("Order not found")

        order.status = status
        order.filled_quantity = Decimal(str(filled_quantity))
        self.db.add(order)

        # Аудит
        audit = OrderAudit(
            order_id=order.id,
            user_id=order.user_id,
            action="STATUS_CHANGED",
            old_status=order.status,
            new_status=status,
            metadata={"filled_quantity": str(filled_quantity)},
        )
        self.db.add(audit)

        await self.db.commit()
        logger.info("Order status updated", order_id=str(order.id), status=status)

    async def get_orders(
        self, user_id: str, status: str | None = None, limit: int = 100, offset: int = 0
    ):
        """Получение списка заявок."""
        query = select(Order).where(Order.user_id == UUID(user_id))
        count_query = (
            select(func.count())
            .select_from(Order)
            .where(Order.user_id == UUID(user_id))
        )

        if status:
            query = query.where(Order.status == status)
            count_query = count_query.where(Order.status == status)

        total_result = await self.db.execute(count_query)
        total = total_result.scalar()

        query = query.order_by(Order.created_at.desc()).limit(limit).offset(offset)
        result = await self.db.execute(query)
        orders = result.scalars().all()

        return list(orders), total

    async def get_order_by_id(self, order_id: str, user_id: str) -> Order:
        """Получение заявки по ID."""
        stmt = select(Order).where(Order.id == UUID(order_id))
        result = await self.db.execute(stmt)
        order = result.scalar_one_or_none()

        if not order:
            raise ValueError("Order not found")

        if str(order.user_id) != user_id:
            raise PermissionError("You are not the owner of this order")

        return order
