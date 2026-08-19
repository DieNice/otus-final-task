"""
FastStream Consumer для Execution Service.
Слушает trade.executed, выполняет финализацию, публикует trade.finalized.
"""

from datetime import datetime
from typing import Any

from faststream import Logger
from faststream.kafka import KafkaBroker
from loguru import logger

from app.config import config
from app.models import TradeExecutedEvent, TradeFailedEvent, TradeFinalizedEvent
from app.providers.grpc_client import account_client, oms_client
from app.providers.redis_client import redis_client

# Создаем брокер
broker = KafkaBroker(config.kafka_bootstrap_servers, compression_type="gzip")


async def publish_trade_finalized(event: TradeFinalizedEvent) -> None:
    """Публикует событие trade.finalized в Kafka."""
    await broker.publish(
        event.model_dump(),
        topic=config.kafka_trade_finalized_topic,
        key=event.symbol.encode("utf-8"),
    )


async def publish_trade_failed(event: TradeFailedEvent) -> None:
    """Публикует событие trade.failed в Kafka."""
    await broker.publish(
        event.model_dump(),
        topic=config.kafka_trade_failed_topic,
        key=event.symbol.encode("utf-8"),
    )


async def publish_to_dlq(event: TradeExecutedEvent, error: str) -> None:
    """
    Отправляет событие в Dead Letter Queue для ручного разбора.
    """
    dlq_topic = f"{config.kafka_trade_executed_topic}.dlq"
    await broker.publish(
        {
            "event": event.model_dump(),
            "error": error,
            "timestamp": datetime.utcnow().isoformat(),
        },
        topic=dlq_topic,
        key=event.symbol.encode("utf-8"),
    )


# ==================== CONSUMER ====================


@broker.subscriber(
    config.kafka_trade_executed_topic, group_id=config.kafka_consumer_group
)
async def handle_trade_executed(message: dict[str, Any], logger: Logger) -> None:
    """
    Обрабатывает событие trade.executed.
    1. Проверяет идемпотентность
    2. Обновляет статусы заявок в OMS
    3. Финализирует сделку в Account Service
    4. Публикует trade.finalized
    """
    try:
        # Парсим событие
        event = TradeExecutedEvent(**message)
        trade_id = event.trade_id

        logger.info(
            f"Received trade.executed {trade_id=},{event.symbol=},{event.price=},{event.quantity=}",
        )

        # 1. Проверка идемпотентности
        if await redis_client.is_trade_processed(trade_id):
            logger.warning(f"Trade already processed (idempotent) {trade_id=}")
            return

        # 2. Получаем счетчик ретраев
        retry_count = await redis_client.get_retry_count(trade_id)
        if retry_count >= config.max_retries:
            logger.error(
                f"Max retries exceeded, sending to DLQ. {trade_id=},{retry_count=}",
            )
            await publish_to_dlq(event, f"Max retries exceeded: {retry_count}")
            return

        # 3. Обновляем статусы заявок в OMS
        logger.info(
            f"Updating order statuses in OMS. {trade_id=},{event.buy_order_id=},{event.sell_order_id}",
        )

        try:
            # Покупатель
            await oms_client.update_order_status(
                order_id=event.buy_order_id,
                status=event.buy_order_status,
                filled_quantity=event.buy_filled_quantity,
            )

            # Продавец
            await oms_client.update_order_status(
                order_id=event.sell_order_id,
                status=event.sell_order_status,
                filled_quantity=event.sell_filled_quantity,
            )

            logger.info(f"Order statuses updated in OMS. {trade_id=}")

        except Exception as e:
            logger.error(f"Failed to update order statuses. {trade_id=}, {e}")
            await redis_client.increment_retry_count(trade_id)
            raise

        # 4. Финализируем сделку в Account Service
        logger.info(
            f"Finalizing trade in Account Service. {trade_id=},{event.buyer_id=},{event.seller_id=}",
        )

        try:
            result = await account_client.finalize_trade(
                buyer_id=event.buyer_id,
                seller_id=event.seller_id,
                symbol=event.symbol,
                price=event.price,
                quantity=event.quantity,
                trade_id=trade_id,
            )

            if not result["success"]:
                logger.error(
                    f"Account Service finalization failed. {trade_id=},{result["message"]=}",
                )
                await redis_client.increment_retry_count(trade_id)
                raise ValueError(f"Account finalization failed: {result['message']}")

            logger.info(
                f"Trade finalized in Account Service. {trade_id=},{result["buyer_new_balance"]=},{result["seller_new_balance"]=}",
            )

        except Exception as e:
            logger.error(f"Failed to finalize in Account Service. {trade_id=},{e}")
            await redis_client.increment_retry_count(trade_id)
            raise

        # 5. Отмечаем сделку как обработанную
        await redis_client.mark_trade_processed(trade_id)
        await redis_client.clear_retry_count(trade_id)

        # 6. Публикуем trade.finalized
        finalized_event = TradeFinalizedEvent(
            trade_id=trade_id,
            symbol=event.symbol,
            buyer_id=event.buyer_id,
            seller_id=event.seller_id,
            price=event.price,
            quantity=event.quantity,
            buy_order_id=event.buy_order_id,
            sell_order_id=event.sell_order_id,
            timestamp=datetime.utcnow().isoformat(),
        )

        await publish_trade_finalized(finalized_event)

        logger.info(f"Trade finalized successfully. {trade_id=},{event.symbol=}")

    except Exception as e:
        logger.error(f"Failed to process trade.executed. {e}")

        # Отправляем в DLQ
        if "event" in locals():
            await publish_to_dlq(event, str(e))
            await redis_client.increment_retry_count(event.trade_id)
