from __future__ import annotations

from datetime import datetime

from faststream.kafka import KafkaBroker

from app.config import config


async def publish_trade_executed(
    trade_id: str,
    buy_order_id: str,
    sell_order_id: str,
    buyer_id: str,
    seller_id: str,
    symbol: str,
    price: float,
    quantity: float,
    buy_filled_quantity: float,
    sell_filled_quantity: float,
    buy_remaining: float,
    sell_remaining: float,
    buy_order_status: str,
    sell_order_status: str,
    buy_original_quantity: float,
    sell_original_quantity: float,
    timestamp: str,
    broker: KafkaBroker,
) -> None:
    """
    Публикует событие trade.executed в Kafka.
    Execution Service подписан на это событие.
    """
    await broker.publish(
        {
            "trade_id": trade_id,
            "buy_order_id": buy_order_id,
            "sell_order_id": sell_order_id,
            "buyer_id": buyer_id,
            "seller_id": seller_id,
            "symbol": symbol,
            "price": price,
            "quantity": quantity,
            "buy_filled_quantity": buy_filled_quantity,
            "sell_filled_quantity": sell_filled_quantity,
            "buy_remaining": buy_remaining,
            "sell_remaining": sell_remaining,
            "buy_order_status": buy_order_status,
            "sell_order_status": sell_order_status,
            "buy_original_quantity": buy_original_quantity,
            "sell_original_quantity": sell_original_quantity,
            "timestamp": timestamp,
        },
        topic=config.kafka_trade_executed_topic,
        key=symbol.encode("utf-8"),
    )


async def publish_trade_failed(
    broker: KafkaBroker,
    trade_id: str | None = None,
    order_id: str | None = None,
    symbol: str | None = None,
    reason: str | None = None,
    buy_order_id: str | None = None,
    sell_order_id: str | None = None,
) -> None:
    """Публикует событие о провале сделки."""
    await broker.publish(
        {
            "trade_id": trade_id,
            "order_id": order_id,
            "symbol": symbol,
            "reason": reason,
            "buy_order_id": buy_order_id,
            "sell_order_id": sell_order_id,
            "timestamp": datetime.utcnow().isoformat(),
        },
        topic=config.kafka_trade_failed_topic,
        key=(symbol or "").encode("utf-8"),
    )
