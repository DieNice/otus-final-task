"""
Outbox worker для гарантированной доставки событий в Kafka.

Паттерн Transactional Outbox:
1. События сохраняются в БД в той же транзакции, что и основные данные
2. Фоновый воркер читает PENDING события и отправляет их в Kafka
3. При успешной отправке статус меняется на SENT
4. При ошибке статус меняется на FAILED с инкрементом retry_count
5. После 10 неудачных попыток событие помечается как permanently_failed
"""

import asyncio
import json
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

from app.config import config
from app.db import async_session
from app.models import Outbox
from app.providers.kafka_producer import broker
from loguru import logger
from sqlalchemy import and_, delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession


class OutboxWorker:
    """
    Воркер для обработки Outbox событий.
    Использует паттерн Singleton для предотвращения множественных запусков.
    """

    _instance = None
    _running = False
    _task: asyncio.Task | None = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        self.max_retries = 10
        self.batch_size = 100
        self.poll_interval = config.outbox_poll_interval_seconds
        self.retry_delay_seconds = 5

    async def start(self):
        """Запуск воркера в фоновой задаче."""
        if self._running:
            logger.warning("Outbox worker is already running")
            return

        self._running = True
        self._task = asyncio.create_task(self._run())
        logger.info("Outbox worker started")

    async def stop(self):
        """Остановка воркера."""
        if not self._running:
            return

        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Outbox worker stopped")

    async def _run(self):
        """Основной цикл воркера."""
        logger.info(
            "Outbox worker loop started",
            batch_size=self.batch_size,
            poll_interval=self.poll_interval,
            max_retries=self.max_retries,
        )

        while self._running:
            try:
                # Обрабатываем PENDING события
                await self._process_pending_events()

                # Также обрабатываем FAILED события, которые можно повторить
                # (с ограничением по времени и количеству попыток)
                await self._process_retryable_failed_events()

                # Удаляем старые SENT события (очистка)
                if datetime.utcnow().minute % 5 == 0:  # Раз в 5 минут
                    await self._cleanup_old_events()

                # Ждем перед следующей итерацией
                await asyncio.sleep(self.poll_interval)

            except asyncio.CancelledError:
                logger.info("Outbox worker cancelled")
                break
            except Exception as e:
                logger.error("Outbox worker loop error", error=str(e), exc_info=True)
                await asyncio.sleep(self.retry_delay_seconds)

    async def _process_pending_events(self):
        """
        Обработка PENDING событий.
        Отправляет их в Kafka и обновляет статус.
        """
        try:
            async with async_session() as session:
                # Получаем PENDING события с максимальным числом попыток
                result = await session.execute(
                    select(Outbox)
                    .where(Outbox.status == "PENDING")
                    .order_by(Outbox.created_at)
                    .limit(self.batch_size)
                )
                events = result.scalars().all()

                if not events:
                    return

                logger.debug(f"Found {len(events)} pending outbox events")

                for event in events:
                    await self._publish_event(event, session)

                await session.commit()

        except Exception as e:
            logger.error("Error processing pending events", error=str(e), exc_info=True)
            raise

    async def _process_retryable_failed_events(self):
        """
        Обработка FAILED событий, которые можно повторить.
        Повторяем только события с retry_count < max_retries и не старше 1 часа.
        """
        try:
            async with async_session() as session:
                # Находим FAILED события, которые можно повторить
                one_hour_ago = datetime.utcnow() - timedelta(hours=1)

                result = await session.execute(
                    select(Outbox)
                    .where(
                        and_(
                            Outbox.status == "FAILED",
                            Outbox.retry_count < self.max_retries,
                            Outbox.updated_at > one_hour_ago,
                        )
                    )
                    .order_by(Outbox.created_at)
                    .limit(self.batch_size // 2)
                )
                events = result.scalars().all()

                if not events:
                    return

                logger.info(
                    f"Retrying {len(events)} failed events", events_count=len(events)
                )

                for event in events:
                    # Меняем статус на PENDING и повторяем
                    event.status = "PENDING"
                    session.add(event)
                    await self._publish_event(event, session)

                await session.commit()

        except Exception as e:
            logger.error(
                "Error processing retryable failed events", error=str(e), exc_info=True
            )
            raise

    async def _publish_event(self, event: Outbox, session: AsyncSession):
        """
        Отправляет одно событие в Kafka и обновляет его статус.

        Args:
            event: Объект Outbox
            session: Сессия SQLAlchemy
        """
        try:
            # Сериализуем payload (если это dict или строка)
            payload = event.payload
            if isinstance(payload, dict):
                message = json.dumps(payload, default=self._json_encoder)
            else:
                message = (
                    payload
                    if isinstance(payload, str)
                    else json.dumps(payload, default=self._json_encoder)
                )

            # Получаем ключ для партиционирования (символ)
            key = None
            if isinstance(event.payload, dict):
                key = event.payload.get("symbol", "").encode("utf-8")
            elif isinstance(event.payload, str):
                try:
                    payload_dict = json.loads(event.payload)
                    key = payload_dict.get("symbol", "").encode("utf-8")
                except Exception:
                    pass

            # Отправляем в Kafka
            await broker.publish(
                message=message,
                topic=event.event_type,
                key=key,
                headers={
                    "event_id": str(event.id),
                    "event_type": event.event_type,
                    "retry_count": str(event.retry_count),
                    "timestamp": event.created_at.isoformat()
                    if event.created_at
                    else "",
                },
            )

            # Обновляем статус на SENT
            await session.execute(
                update(Outbox)
                .where(Outbox.id == event.id)
                .values(
                    status="SENT",
                    error_message=None,  # Очищаем предыдущую ошибку
                    updated_at=func.now(),
                )
            )

            logger.debug(
                "Outbox event sent successfully",
                event_id=str(event.id),
                event_type=event.event_type,
                topic=event.event_type,
            )

        except Exception as e:
            # Обновляем статус на FAILED с инкрементом retry_count
            new_retry_count = event.retry_count + 1
            new_status = "FAILED" if new_retry_count >= self.max_retries else "PENDING"

            await session.execute(
                update(Outbox)
                .where(Outbox.id == event.id)
                .values(
                    status=new_status,
                    retry_count=new_retry_count,
                    error_message=str(e),
                    updated_at=func.now(),
                )
            )

            if new_retry_count >= self.max_retries:
                logger.error(
                    "Outbox event permanently failed",
                    event_id=str(event.id),
                    event_type=event.event_type,
                    retry_count=new_retry_count,
                    error=str(e),
                )
            else:
                logger.warning(
                    "Outbox event failed, will retry",
                    event_id=str(event.id),
                    event_type=event.event_type,
                    retry_count=new_retry_count,
                    error=str(e),
                )

            # Не пробрасываем исключение дальше, чтобы не прерывать цикл
            # (событие останется в БД и будет повторено позже)

    async def _cleanup_old_events(self):
        """
        Удаляет старые SENT события из outbox.
        Чтобы таблица не разрасталась бесконечно.
        """
        try:
            async with async_session() as session:
                # Удаляем SENT события старше 7 дней
                seven_days_ago = datetime.utcnow() - timedelta(days=7)

                result = await session.execute(
                    delete(Outbox).where(
                        and_(
                            Outbox.status == "SENT", Outbox.updated_at < seven_days_ago
                        )
                    )
                )

                deleted_count = result.rowcount
                if deleted_count > 0:
                    logger.info(
                        "Cleaned up old outbox events", deleted_count=deleted_count
                    )

                await session.commit()

        except Exception as e:
            logger.error("Error cleaning up old events", error=str(e), exc_info=True)

    @staticmethod
    def _json_encoder(obj):
        """Кастомный JSON-кодер для сложных типов."""
        if isinstance(obj, Decimal):
            return float(obj)
        if isinstance(obj, UUID):
            return str(obj)
        if isinstance(obj, datetime):
            return obj.isoformat()
        if hasattr(obj, "__dict__"):
            return obj.__dict__
        raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


# Глобальный экземпляр воркера
_worker = OutboxWorker()


# Функции для управления воркером
async def start_outbox_worker():
    """Запуск Outbox worker."""
    await _worker.start()


async def stop_outbox_worker():
    """Остановка Outbox worker."""
    await _worker.stop()


async def outbox_worker():
    """
    Возвращает экземпляр OutboxWorker.
    Используется для совместимости с существующим кодом.
    """
    return _worker


# Утилита для ручной отправки события в Outbox
async def add_outbox_event(
    event_type: str, payload: dict[str, Any], session: AsyncSession
) -> Outbox:
    """
    Добавляет событие в Outbox.
    Используется для ручного добавления событий (например, при отмене заявки).

    Args:
        event_type: Тип события (например, "order.created")
        payload: Данные события
        session: Сессия SQLAlchemy

    Returns:
        Созданный объект Outbox
    """
    outbox = Outbox(
        event_type=event_type, payload=payload, status="PENDING", retry_count=0
    )
    session.add(outbox)
    await session.flush()

    logger.debug("Outbox event added", event_id=str(outbox.id), event_type=event_type)

    return outbox


# Утилита для проверки статуса Outbox
async def get_outbox_stats() -> dict[str, int]:
    """
    Возвращает статистику по Outbox таблице.
    Полезно для мониторинга.

    Returns:
        Словарь с количеством событий по статусам
    """
    try:
        async with async_session() as session:
            result = await session.execute(
                select(Outbox.status, func.count()).group_by(Outbox.status)
            )
            stats = {status: count for status, count in result.all()}

            return {
                "pending": stats.get("PENDING", 0),
                "sent": stats.get("SENT", 0),
                "failed": stats.get("FAILED", 0),
                "total": sum(stats.values()),
            }

    except Exception as e:
        logger.error(f"Error getting outbox stats: {e}")
        return {"error": str(e)}
