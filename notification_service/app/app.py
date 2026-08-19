from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI
from loguru import logger

from app.api.notification_router import trades_router
from app.config import config
from app.kafka_consumer import broker


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Управление жизненным циклом приложения."""
    logger.info(f"Starting {config.service_name}")

    logger.info(f"Kafka bootstrap servers: {config.kafka_bootstrap_servers}")

    logger.info(f"Service {config.service_name} started successfully")
    async with broker:
        await broker.start()
        yield
        await broker.stop()
    logger.info("Shutting down...")
    logger.info("Service stopped")


def create_app() -> FastAPI:
    app = FastAPI(title=f"{config.service_name} API", lifespan=lifespan)

    app.include_router(trades_router)
    return app


app = create_app()
