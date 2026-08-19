from __future__ import annotations

"""
Pydantic модели для Execution Service.
"""


from pydantic import BaseModel


class TradeExecutedEvent(BaseModel):
    """Событие trade.executed из Kafka."""

    trade_id: str
    buy_order_id: str
    sell_order_id: str
    buyer_id: str
    seller_id: str
    symbol: str
    price: float
    quantity: float
    buy_filled_quantity: float
    sell_filled_quantity: float
    buy_remaining: float
    sell_remaining: float
    buy_order_status: str
    sell_order_status: str
    buy_original_quantity: float
    sell_original_quantity: float
    timestamp: str


class TradeFinalizedEvent(BaseModel):
    """Событие trade.finalized для публикации в Kafka."""

    trade_id: str
    symbol: str
    buyer_id: str
    seller_id: str
    price: float
    quantity: float
    buy_order_id: str
    sell_order_id: str
    timestamp: str


class TradeFailedEvent(BaseModel):
    """Событие trade.failed для публикации в Kafka."""

    trade_id: str
    symbol: str
    reason: str
    buy_order_id: str | None = None
    sell_order_id: str | None = None
    timestamp: str


class OrderStatusUpdate(BaseModel):
    """Запрос на обновление статуса заявки в OMS."""

    order_id: str
    status: str
    filled_quantity: float


class TradeFinalizationResult(BaseModel):
    """Результат финализации сделки."""

    success: bool
    message: str
    buyer_new_balance: float | None = None
    seller_new_balance: float | None = None
