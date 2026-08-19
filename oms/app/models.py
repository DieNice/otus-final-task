import datetime as dt
import uuid
from datetime import datetime

from sqlalchemy import (
    JSON,
    DateTime,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase): ...


class Order(Base):
    """Заказ на покупку ценных бумаг"""

    __tablename__ = "orders"
    __table_args__ = (
        Index("idx_orders_user_status", "user_id", "status"),
        Index("idx_orders_created_at", "created_at"),
    )

    id: Mapped[PGUUID] = mapped_column(PGUUID, primary_key=True, default=uuid.uuid4)
    user_id: Mapped[PGUUID] = mapped_column(PGUUID, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(20), nullable=False)
    side: Mapped[str] = mapped_column(String(4), nullable=False)  # BUY / SELL
    order_type: Mapped[str] = mapped_column(
        String(10), nullable=False
    )  # LIMIT / MARKET
    price: Mapped[float] = mapped_column(Numeric(18, 6), nullable=True)  # для LIMIT
    quantity: Mapped[float] = mapped_column(Numeric(18, 6), nullable=False)
    filled_quantity: Mapped[float] = mapped_column(Numeric(18, 6), default=0)
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="PENDING"
    )  # PENDING, PARTIALLY_FILLED, FILLED, CANCELLED, REJECTED
    idempotency_key: Mapped[PGUUID] = mapped_column(PGUUID, unique=True, nullable=False)
    version: Mapped[int] = mapped_column(Integer, default=1)  # Оптимистичная блокировка
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        onupdate=func.now(),
        default=datetime.now(tz=dt.timezone.utc),
    )


class Outbox(Base):
    """Паттерн Outbox для записи"""

    __tablename__ = "outbox"
    __table_args__ = (Index("idx_outbox_status_created", "status", "created_at"),)

    id: Mapped[PGUUID] = mapped_column(PGUUID, primary_key=True, default=uuid.uuid4)
    event_type: Mapped[str] = mapped_column(String(50), nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="PENDING"
    )  # PENDING, SENT, FAILED
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    error_message: Mapped[str] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        onupdate=func.now(),
        default=datetime.now(tz=dt.timezone.utc),
    )


class OrderAudit(Base):
    __tablename__ = "order_audit"

    id: Mapped[PGUUID] = mapped_column(PGUUID, primary_key=True, default=uuid.uuid4)
    order_id: Mapped[PGUUID] = mapped_column(PGUUID, nullable=False, index=True)
    user_id: Mapped[PGUUID] = mapped_column(PGUUID, nullable=False)
    action: Mapped[str] = mapped_column(
        String(20), nullable=False
    )  # CREATED, CANCELLED, STATUS_CHANGED
    old_status: Mapped[str] = mapped_column(String(20), nullable=True)
    new_status: Mapped[str] = mapped_column(String(20), nullable=True)
    extra: Mapped[dict] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
