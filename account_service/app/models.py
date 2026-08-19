import datetime as dt
import uuid
from datetime import datetime

from sqlalchemy import (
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


class Account(Base):
    """Счет пользователя для одной валюты/актива."""

    __tablename__ = "accounts"
    __table_args__ = (
        Index("idx_accounts_user_currency", "user_id", "currency", unique=True),
        Index("idx_accounts_user_id", "user_id"),
    )

    id: Mapped[PGUUID] = mapped_column(PGUUID, primary_key=True, default=uuid.uuid4)
    user_id: Mapped[PGUUID] = mapped_column(PGUUID, nullable=False)
    currency: Mapped[str] = mapped_column(
        String(20), nullable=False
    )  # USD, BTC, AAPL, etc.
    balance: Mapped[float] = mapped_column(Numeric(18, 6), nullable=False, default=0)
    frozen: Mapped[float] = mapped_column(Numeric(18, 6), nullable=False, default=0)
    version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1
    )  # Оптимистичная блокировка
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        default=datetime.now(tz=dt.timezone.utc),
    )
    updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), onupdate=func.now()
    )


class Transaction(Base):
    """Аудит всех операций."""

    __tablename__ = "transactions"
    __table_args__ = (
        Index("idx_transactions_user_id", "user_id"),
        Index("idx_transactions_reference_id", "reference_id"),
        Index("idx_transactions_created_at", "created_at"),
    )

    id: Mapped[PGUUID] = mapped_column(PGUUID, primary_key=True, default=uuid.uuid4)
    user_id: Mapped[PGUUID] = mapped_column(PGUUID, nullable=False)
    transaction_type: Mapped[str] = mapped_column(
        String(30), nullable=False
    )  # DEPOSIT, WITHDRAW, RESERVE, RELEASE, TRADE_BUY, TRADE_SELL
    amount: Mapped[float] = mapped_column(Numeric(18, 6), nullable=False)
    currency: Mapped[str] = mapped_column(String(20), nullable=False)
    balance_after: Mapped[float] = mapped_column(
        Numeric(18, 6), nullable=True
    )  # Баланс после операции
    reference_id: Mapped[str | None] = mapped_column(
        String(50), nullable=True
    )  # order_id, trade_id
    description: Mapped[str] = mapped_column(Text, nullable=True)
    idempotency_key: Mapped[str | None] = mapped_column(
        String(100), nullable=True, index=True
    )
    meta: Mapped[str | None] = mapped_column(Text, nullable=True)  # JSON с доп. данными
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        default=datetime.now(tz=dt.timezone.utc),
    )


class IdempotencyKey(Base):
    """Хранилище ключей идемпотентности (дубль с Redis)."""

    __tablename__ = "idempotency_keys"
    __table_args__ = (Index("idx_idempotency_key", "key", unique=True),)

    id: Mapped[PGUUID] = mapped_column(PGUUID, primary_key=True, default=uuid.uuid4)
    key: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    reference_id: Mapped[str] = mapped_column(String(50), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        default=datetime.now(tz=dt.timezone.utc),
    )
