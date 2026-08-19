"""
FastStream Consumer для Order Book Service.
ТОЛЬКО слушает order.created и order.cancelled.
Публикует trade.executed.
НЕ вызывает OMS и Account Service.
"""

from typing import Annotated

from faststream import Context, Logger

from app.app import broker
from app.config import config
from app.providers.redis_client import redis_client
from app.publishers import publish_trade_failed
from app.schemas import OrderCancelledEvent, OrderCreatedEvent


@broker.subscriber(
    config.kafka_order_created_topic,
    group_id=config.kafka_consumer_group,
)
async def handle_order_created(
    message: OrderCreatedEvent,
    logger: Logger,
    matching_engines: Annotated[dict, Context()],
) -> None:
    """
    Обрабатывает событие создания заявки.
    ✅ ТОЛЬКО матчинг и публикация trade.executed
    """
    try:
        order_id = message.order_id
        symbol = message.symbol
        side = message.side
        price = message.price
        quantity = message.quantity
        user_id = message.user_id
        order_type = message.order_type

        logger.info(
            f"Received order.created {order_id=},{symbol=},{side=},{price=},{quantity=}"
        )

        engine = matching_engines[symbol]

        order_data = {
            "order_id": order_id,
            "symbol": symbol,
            "side": side,
            "price": float(price) if price else 0,
            "quantity": quantity,
            "user_id": user_id,
            "order_type": order_type,
            "filled_quantity": 0.0,
        }

        await engine.process_order(order_data)

    except Exception as e:
        logger.error(f"Error processing order.created: {e}", exc_info=True)
        if message.order_id:
            await publish_trade_failed(
                order_id=message.order_id,
                symbol=message.symbol,
                reason=str(e),
                broker=broker,
            )


@broker.subscriber(
    config.kafka_order_cancelled_topic,
    group_id=config.kafka_consumer_group,
)
async def handle_order_cancelled(message: OrderCancelledEvent, logger: Logger) -> None:
    """
    Обрабатывает событие отмены заявки.
    ✅ ТОЛЬКО удаляет из стакана
    """
    try:
        order_id = message.order_id
        symbol = message.symbol
        side = message.side

        logger.info(f"Received order.cancelled {order_id=}, {symbol=}")

        removed = await redis_client.remove_order(order_id, symbol, side)

        if removed:
            logger.info(f"Order removed from book {order_id=}")
        else:
            logger.warning(f"Order not found in book {order_id=}")

    except Exception as e:
        logger.error(f"Error processing order.cancelled: {e}", exc_info=True)
