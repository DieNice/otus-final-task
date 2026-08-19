"""
FastStream Consumer для Notification Service.
Слушает trade.finalized и сохраняет в БД.
"""

from __future__ import annotations

from faststream import Logger
from faststream.kafka import KafkaBroker
from loguru import logger

from app.config import config
from app.db import async_session
from app.schemas import TradeFinalizedEvent
from app.services.trade_service import TradeService

broker = KafkaBroker(config.kafka_bootstrap_servers, compression_type="gzip")


@broker.subscriber(
    config.kafka_trade_finalized_topic, group_id=config.kafka_consumer_group
)
async def handle_trade_finalized(event: TradeFinalizedEvent, logger: Logger) -> None:
    """
    Обрабатывает событие trade.finalized.
    Сохраняет сделку в базу данных.
    """
    try:
        logger.info(
            f"Received trade.finalized {event.trade_id=}{event.symbol=}{event.price=}{event.quantity=}"
        )

        # Сохраняем в БД
        async with async_session() as db:
            service = TradeService(db)
            await service.save_trade(event)

        logger.info(f"Trade saved successfully {event.trade_id=}")

    except Exception as e:
        logger.error(f"Error processing trade.finalized: {e}", exc_info=True)
