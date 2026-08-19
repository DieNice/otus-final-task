import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, Index, Integer, Numeric, String, Text
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.sql import func


class Base(DeclarativeBase):
    pass


class Trade(Base):
    """Модель совершенной сделки."""

    __tablename__ = "trades"
    __table_args__ = (
        Index("idx_trades_symbol", "symbol"),
        Index("idx_trades_buyer_id", "buyer_id"),
        Index("idx_trades_seller_id", "seller_id"),
        Index("idx_trades_created_at", "created_at"),
        Index("idx_trades_trade_id", "trade_id", unique=True),
    )

    id: Mapped[uuid.UUID] = mapped_column(PGUUID, primary_key=True, default=uuid.uuid4)
    trade_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    symbol: Mapped[str] = mapped_column(String(20), nullable=False)
    buyer_id: Mapped[uuid.UUID] = mapped_column(PGUUID, nullable=False)
    seller_id: Mapped[uuid.UUID] = mapped_column(PGUUID, nullable=False)
    price: Mapped[float] = mapped_column(Numeric(18, 6), nullable=False)
    quantity: Mapped[float] = mapped_column(Numeric(18, 6), nullable=False)
    buy_order_id: Mapped[uuid.UUID] = mapped_column(PGUUID, nullable=False)
    sell_order_id: Mapped[uuid.UUID] = mapped_column(PGUUID, nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="COMPLETED")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), onupdate=func.now()
    )

    def to_dict(self) -> dict:
        """Преобразует модель в словарь."""
        return {
            "trade_id": self.trade_id,
            "symbol": self.symbol,
            "buyer_id": str(self.buyer_id),
            "seller_id": str(self.seller_id),
            "price": float(self.price),
            "quantity": float(self.quantity),
            "buy_order_id": str(self.buy_order_id),
            "sell_order_id": str(self.sell_order_id),
            "status": self.status,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }
