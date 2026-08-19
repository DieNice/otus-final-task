from __future__ import annotations

from pydantic import BaseModel, Field


class OrderCreatedEvent(BaseModel):
    """Событие создания заявки."""

    order_id: str
    user_id: str
    symbol: str
    side: str
    order_type: str = Field(default="LIMIT")
    price: float | None = None
    quantity: float = Field(default=0.0)
    timestamp: str


class OrderCancelledEvent(BaseModel):
    """Событие отмены заявки."""

    order_id: str
    user_id: str
    symbol: str
    side: str = "UNKNOWN"
    reason: str = "User cancelled"
    timestamp: str
