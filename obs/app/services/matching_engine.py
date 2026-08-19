"""
Движок матчинга заявок.
Order Book Service - ТОЛЬКО матчинг и публикация trade.executed.
НЕ обновляет статусы в OMS.
НЕ финализирует балансы в Account.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from app.providers.redis_client import redis_client
from app.publishers import publish_trade_executed, publish_trade_failed
from faststream.kafka import KafkaBroker
from loguru import logger


class MatchingEngine:
    """
    Матчинг-движок для одного символа.
    Только находит встречные заявки и публикует trade.executed.
    """

    def __init__(self, symbol: str, broker: KafkaBroker) -> None:
        self.symbol = symbol
        self._running = False
        self._broker = broker

    async def process_order(self, order_data: dict[str, Any]) -> None:
        """
        Обрабатывает одну заявку.
        """
        order_id = order_data["order_id"]
        user_id = order_data["user_id"]
        side = order_data["side"]
        price = order_data["price"]
        quantity = order_data["quantity"]
        order_type = order_data["order_type"]

        logger.info(
            "Processing order",
            order_id=order_id,
            symbol=self.symbol,
            side=side,
            price=price,
            quantity=quantity,
        )

        # Если MARKET ордер — исполняем по лучшей цене
        if order_type == "MARKET":
            await self._process_market_order(order_data)
            return

        # LIMIT ордер
        remaining = quantity
        trades_executed = []
        matched_order_ids = set()  # ✅ Отслеживаем встречные заявки для удаления

        while remaining > 0:
            # Ищем встречную заявку
            match = await redis_client.find_matching_order(
                symbol=self.symbol,
                side=side,
                price=price,
                quantity=remaining,
                exclude_order_id=order_id,
            )

            if not match:
                break

            # Вычисляем объем сделки
            trade_quantity = min(remaining, match["remaining"])
            trade_price = match["price"] if side == "BUY" else price

            # ✅ Запоминаем ID встречной заявки
            matched_order_ids.add(match["order_id"])

            logger.debug(
                "Found match",
                order_id=order_id,
                match_order_id=match["order_id"],
                trade_price=trade_price,
                trade_quantity=trade_quantity,
            )

            # Сохраняем информацию о сделке
            trades_executed.append(
                {
                    "buy_order_id": order_id if side == "BUY" else match["order_id"],
                    "sell_order_id": match["order_id"] if side == "BUY" else order_id,
                    "buy_user_id": user_id if side == "BUY" else match["user_id"],
                    "sell_user_id": match["user_id"] if side == "BUY" else user_id,
                    "price": trade_price,
                    "quantity": trade_quantity,
                    "buy_remaining": remaining - trade_quantity,
                    "sell_remaining": match["remaining"] - trade_quantity,
                    "buy_original_quantity": quantity,
                    "sell_original_quantity": match["quantity"],
                    "buy_filled_quantity": quantity - remaining + trade_quantity,
                    "sell_filled_quantity": match["quantity"]
                    - match["remaining"]
                    + trade_quantity,
                }
            )

            # ✅ Обновляем остаток встречной заявки в Redis
            new_filled = match["filled_quantity"] + trade_quantity
            await redis_client.update_order_quantity(
                match["order_id"], new_filled, match["quantity"]
            )

            # ✅ Если встречная заявка полностью исполнена — удаляем её из стакана
            if new_filled >= match["quantity"]:
                await redis_client.remove_order(
                    match["order_id"], self.symbol, match["side"]
                )
                logger.debug(
                    "Match order fully filled, removed from book",
                    order_id=match["order_id"],
                    symbol=self.symbol,
                    side=match["side"],
                )

            remaining -= trade_quantity

        # ✅ Обновляем исходную заявку
        if remaining > 0:
            # Заявка не полностью исполнена — обновляем или добавляем в стакан
            filled_quantity = quantity - remaining
            if filled_quantity > 0:
                # Частично исполнена → обновляем в стакане
                await redis_client.update_order_quantity(
                    order_id, filled_quantity, quantity
                )
                logger.info(
                    "Order partially filled, updated in book",
                    order_id=order_id,
                    remaining=remaining,
                    filled=filled_quantity,
                )
            else:
                # Не исполнена → добавляем в стакан
                await redis_client.add_order(
                    order_id=order_id,
                    symbol=self.symbol,
                    side=side,
                    price=price,
                    quantity=quantity,
                    user_id=user_id,
                    order_type=order_type,
                    filled_quantity=0,
                )
                logger.info(
                    "Order added to book (no fill)",
                    order_id=order_id,
                    quantity=quantity,
                )
        else:
            # Полностью исполнена — удаляем из стакана
            await redis_client.remove_order(order_id, self.symbol, side)
            logger.info(
                "Order fully filled, removed from book",
                order_id=order_id,
                symbol=self.symbol,
                side=side,
            )

        # ✅ Публикуем ВСЕ сделки в Kafka
        if trades_executed:
            for trade in trades_executed:
                await self._publish_trade_event(trade)

            logger.info(
                f"Published {len(trades_executed)} trade events",
                order_id=order_id,
                symbol=self.symbol,
            )

    async def _process_market_order(self, order_data: dict[str, Any]) -> None:
        """Обрабатывает MARKET ордер."""
        order_id = order_data["order_id"]
        user_id = order_data["user_id"]
        side = order_data["side"]
        quantity = order_data["quantity"]

        remaining = quantity
        trades_executed = []

        while remaining > 0:
            if side == "BUY":
                match = await redis_client.find_matching_order(
                    symbol=self.symbol,
                    side="BUY",
                    price=float("inf"),
                    quantity=remaining,
                    exclude_order_id=order_id,
                )
                if match:
                    trade_price = match["price"]
                else:
                    break
            else:
                match = await redis_client.find_matching_order(
                    symbol=self.symbol,
                    side="SELL",
                    price=0,
                    quantity=remaining,
                    exclude_order_id=order_id,
                )
                if match:
                    trade_price = match["price"]
                else:
                    break

            if not match:
                break

            trade_quantity = min(remaining, match["remaining"])

            trades_executed.append(
                {
                    "buy_order_id": order_id if side == "BUY" else match["order_id"],
                    "sell_order_id": match["order_id"] if side == "BUY" else order_id,
                    "buy_user_id": user_id if side == "BUY" else match["user_id"],
                    "sell_user_id": match["user_id"] if side == "BUY" else user_id,
                    "price": trade_price,
                    "quantity": trade_quantity,
                    "buy_remaining": remaining - trade_quantity,
                    "sell_remaining": match["remaining"] - trade_quantity,
                    "buy_original_quantity": quantity,
                    "sell_original_quantity": match["quantity"],
                    "buy_filled_quantity": quantity - remaining + trade_quantity,
                    "sell_filled_quantity": match["quantity"]
                    - match["remaining"]
                    + trade_quantity,
                }
            )

            remaining -= trade_quantity

        # Если MARKET ордер не полностью исполнен
        if remaining > 0:
            filled = quantity - remaining
            logger.warning(
                "Market order partially filled (no liquidity)",
                order_id=order_id,
                filled=filled,
                remaining=remaining,
            )
            # Публикуем событие о частичном исполнении
            await publish_trade_failed(
                broker=self._broker,
                order_id=order_id,
                symbol=self.symbol,
                reason=f"PARTIAL_FILL: {filled}/{quantity}",
                # side=side,
            )

        # ✅ Публикуем ВСЕ сделки в Kafka
        for trade in trades_executed:
            await self._publish_trade_event(trade)

    async def _publish_trade_event(self, trade: dict[str, Any]) -> None:
        """
        Публикует событие trade.executed в Kafka.
        Execution Service подписан на это событие.
        """
        trade_id = f"trade_{int(datetime.utcnow().timestamp() * 1000)}_{trade['buy_order_id'][:8]}_{trade['sell_order_id'][:8]}"

        # Определяем статусы заявок
        buy_status = "FILLED" if trade["buy_remaining"] <= 0 else "PARTIALLY_FILLED"
        sell_status = "FILLED" if trade["sell_remaining"] <= 0 else "PARTIALLY_FILLED"

        logger.info(
            "Publishing trade.executed",
            trade_id=trade_id,
            symbol=self.symbol,
            price=trade["price"],
            quantity=trade["quantity"],
            buy_order_id=trade["buy_order_id"],
            sell_order_id=trade["sell_order_id"],
        )

        # ✅ ТОЛЬКО ПУБЛИКУЕМ В KAFKA
        # НЕ вызываем OMS, НЕ вызываем Account!
        await publish_trade_executed(
            broker=self._broker,
            trade_id=trade_id,
            buy_order_id=trade["buy_order_id"],
            sell_order_id=trade["sell_order_id"],
            buyer_id=trade["buy_user_id"],
            seller_id=trade["sell_user_id"],
            symbol=self.symbol,
            price=trade["price"],
            quantity=trade["quantity"],
            buy_filled_quantity=trade["buy_filled_quantity"],
            sell_filled_quantity=trade["sell_filled_quantity"],
            buy_remaining=trade["buy_remaining"],
            sell_remaining=trade["sell_remaining"],
            buy_order_status=buy_status,
            sell_order_status=sell_status,
            buy_original_quantity=trade["buy_original_quantity"],
            sell_original_quantity=trade["sell_original_quantity"],
            timestamp=datetime.utcnow().isoformat(),
        )

    async def cancel_order(self, order_id: str, symbol: str, side: str) -> bool:
        """Отменяет заявку (удаляет из стакана)."""
        return await redis_client.remove_order(order_id, symbol, side)
