from __future__ import annotations

from pydantic import BaseModel


class TradeFinalizedEvent(BaseModel):
    """Событие trade.finalized из Kafka."""

    trade_id: str
    symbol: str
    buyer_id: str
    seller_id: str
    price: float
    quantity: float
    buy_order_id: str
    sell_order_id: str
    timestamp: str


class TradeResponse(BaseModel):
    """Ответ API для одной сделки."""

    trade_id: str
    symbol: str
    buyer_id: str
    seller_id: str
    price: float
    quantity: float
    buy_order_id: str
    sell_order_id: str
    status: str
    created_at: str

    class Config:
        from_attributes = True


class TradeListResponse(BaseModel):
    """Ответ API для списка сделок."""

    items: list[TradeResponse]
    total: int
    limit: int
    offset: int


class TradeStatsResponse(BaseModel):
    """Статистика по сделкам."""

    total_trades: int
    total_volume: float
    avg_price: float
    min_price: float
    max_price: float
    symbol: str | None = None
