from __future__ import annotations

from decimal import Decimal
from typing import Any
from uuid import UUID

from app.models import Trade
from app.schemas import TradeFinalizedEvent
from loguru import logger
from sqlalchemy import and_, desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession


class TradeService:
    """Бизнес-логика для работы со сделками."""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def save_trade(self, event: TradeFinalizedEvent) -> Trade:
        """
        Сохраняет сделку в базу данных.
        """
        # Проверяем, существует ли уже сделка
        stmt = select(Trade).where(Trade.trade_id == event.trade_id)
        result = await self.db.execute(stmt)
        existing = result.scalar_one_or_none()

        if existing:
            logger.info(f"Trade {event.trade_id} already exists, skipping")
            return existing

        # Создаём новую запись
        trade = Trade(
            trade_id=event.trade_id,
            symbol=event.symbol,
            buyer_id=UUID(event.buyer_id),
            seller_id=UUID(event.seller_id),
            price=Decimal(str(event.price)),
            quantity=Decimal(str(event.quantity)),
            buy_order_id=UUID(event.buy_order_id),
            sell_order_id=UUID(event.sell_order_id),
            status="COMPLETED",
        )

        self.db.add(trade)
        await self.db.commit()
        await self.db.refresh(trade)

        logger.info(
            "Trade saved to database",
            trade_id=event.trade_id,
            symbol=event.symbol,
            price=event.price,
            quantity=event.quantity,
        )

        return trade

    async def get_trade(self, trade_id: str) -> Trade | None:
        """
        Получает сделку по ID.
        """
        stmt = select(Trade).where(Trade.trade_id == trade_id)
        result = await self.db.execute(stmt)
        return result.scalar_one_or_none()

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
        """
        Получает список сделок с фильтрацией и пагинацией.
        """
        query = select(Trade)
        count_query = select(func.count()).select_from(Trade)

        # Фильтры
        if symbol:
            query = query.where(Trade.symbol == symbol)
            count_query = count_query.where(Trade.symbol == symbol)

        if buyer_id:
            query = query.where(Trade.buyer_id == UUID(buyer_id))
            count_query = count_query.where(Trade.buyer_id == UUID(buyer_id))

        if seller_id:
            query = query.where(Trade.seller_id == UUID(seller_id))
            count_query = count_query.where(Trade.seller_id == UUID(seller_id))

        if status:
            query = query.where(Trade.status == status)
            count_query = count_query.where(Trade.status == status)

        if from_date:
            query = query.where(Trade.created_at >= from_date)
            count_query = count_query.where(Trade.created_at >= from_date)

        if to_date:
            query = query.where(Trade.created_at <= to_date)
            count_query = count_query.where(Trade.created_at <= to_date)

        # Общее количество
        total_result = await self.db.execute(count_query)
        total = total_result.scalar()

        # Пагинация и сортировка
        query = query.order_by(desc(Trade.created_at)).limit(limit).offset(offset)
        result = await self.db.execute(query)
        trades = result.scalars().all()

        return {"items": trades, "total": total, "limit": limit, "offset": offset}

    async def get_stats(self, symbol: str | None = None) -> dict[str, Any]:
        """
        Получает статистику по сделкам.
        """
        query = select(
            func.count().label("total_trades"),
            func.sum(Trade.quantity).label("total_quantity"),
            func.avg(Trade.price).label("avg_price"),
            func.min(Trade.price).label("min_price"),
            func.max(Trade.price).label("max_price"),
        )

        if symbol:
            query = query.where(Trade.symbol == symbol)

        result = await self.db.execute(query)
        stats = result.first()

        return {
            "symbol": symbol,
            "total_trades": stats.total_trades or 0,
            "total_quantity": float(stats.total_quantity)
            if stats.total_quantity
            else 0,
            "total_volume": float(stats.total_quantity or 0)
            * float(stats.avg_price or 0),
            "avg_price": float(stats.avg_price) if stats.avg_price else 0,
            "min_price": float(stats.min_price) if stats.min_price else 0,
            "max_price": float(stats.max_price) if stats.max_price else 0,
        }
