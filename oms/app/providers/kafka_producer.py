"""
Kafka Producer для OMS Service.
Использует FastStream для публикации событий в Kafka.
"""

import json
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.config import config
from faststream.kafka import KafkaBroker
from loguru import logger

broker = KafkaBroker(
    config.kafka_bootstrap_servers,
    max_request_size=1048576,
    request_timeout_ms=5000,
    compression_type="gzip",
)


class CustomJSONEncoder(json.JSONEncoder):
    def default(self, o):
        if isinstance(o, Decimal):
            return float(o)
        if isinstance(o, UUID):
            return str(o)
        if isinstance(o, datetime):
            return o.isoformat()
        return super().default(o)


async def publish_order_created(order_data: dict) -> None:
    """
    Публиковать событие создания заявки в Kafka.

    Args:
        order_data: Словарь с данными заявки:
            {
                "order_id": str,
                "user_id": str,
                "symbol": str,
                "side": str (BUY/SELL),
                "order_type": str (LIMIT/MARKET),
                "price": str (опционально),
                "quantity": str,
                "timestamp": str (ISO format)
            }
    """
    try:
        # Публикуем в Kafka с ключом = symbol (для гарантии порядка по символу)
        await broker.publish(
            order_data,
            topic=config.order_created_topic,
            key=order_data.get("symbol", "").encode("utf-8"),
            # Заголовки для метаданных
            headers={
                "event_type": "order.created",
                "version": "1.0",
                "timestamp": datetime.utcnow().isoformat(),
            },
        )

        logger.info(
            "Order created event published",
            order_id=order_data.get("order_id"),
            symbol=order_data.get("symbol"),
            topic=config.order_created_topic,
        )

    except Exception as e:
        logger.error(
            "Failed to publish order.created event",
            order_id=order_data.get("order_id"),
            error=str(e),
            exc_info=True,
        )
        raise


async def publish_order_cancelled(order_data: dict) -> None:
    """
    Публиковать событие отмены заявки в Kafka.

    Args:
        order_data: Словарь с данными отмены:
            {
                "order_id": str,
                "user_id": str,
                "symbol": str,
                "reason": str,
                "timestamp": str (ISO format)
            }
    """
    try:
        await broker.publish(
            order_data,
            topic=config.order_cancelled_topic,
            key=order_data.get("symbol", "").encode("utf-8"),
            headers={
                "event_type": "order.cancelled",
                "version": "1.0",
                "timestamp": datetime.utcnow().isoformat(),
            },
        )

        logger.info(
            "Order cancelled event published",
            order_id=order_data.get("order_id"),
            symbol=order_data.get("symbol"),
            topic=config.order_cancelled_topic,
        )

    except Exception as e:
        logger.error(
            "Failed to publish order.cancelled event",
            order_id=order_data.get("order_id"),
            error=str(e),
            exc_info=True,
        )
        raise


async def publish_order_failed(order_data: dict) -> None:
    """
    Публиковать событие провала заявки в Kafka.

    Args:
        order_data: Словарь с данными провала:
            {
                "order_id": str,
                "user_id": str,
                "symbol": str,
                "reason": str,
                "timestamp": str (ISO format)
            }
    """
    try:
        await broker.publish(
            order_data,
            topic=config.order_failed_topic,
            key=order_data.get("symbol", "").encode("utf-8"),
            headers={
                "event_type": "order.failed",
                "version": "1.0",
                "timestamp": datetime.utcnow().isoformat(),
            },
        )

        logger.info(
            "Order failed event published",
            order_id=order_data.get("order_id"),
            symbol=order_data.get("symbol"),
            topic=config.order_failed_topic,
        )

    except Exception as e:
        logger.error(
            "Failed to publish order.failed event",
            order_id=order_data.get("order_id"),
            error=str(e),
            exc_info=True,
        )
        raise
