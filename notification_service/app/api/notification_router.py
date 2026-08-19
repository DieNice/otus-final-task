from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.schemas import TradeListResponse, TradeResponse, TradeStatsResponse
from app.services.trade_service import TradeService

trades_router = APIRouter(prefix="/api/v1/trades", tags=["trades"])


@trades_router.get("/", response_model=TradeListResponse)
async def get_trades(
    symbol: str | None = Query(None, description="Filter by symbol"),
    buyer_id: str | None = Query(None, description="Filter by buyer ID"),
    seller_id: str | None = Query(None, description="Filter by seller ID"),
    status: str | None = Query(None, description="Filter by status"),
    from_date: str | None = Query(None, description="From date (ISO format)"),
    to_date: str | None = Query(None, description="To date (ISO format)"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_session),
):
    """
    Получить список сделок с фильтрацией и пагинацией.
    """
    service = TradeService(db)
    result = await service.get_trades(
        symbol=symbol,
        buyer_id=buyer_id,
        seller_id=seller_id,
        status=status,
        from_date=from_date,
        to_date=to_date,
        limit=limit,
        offset=offset,
    )

    return TradeListResponse(
        items=[TradeResponse(**trade.to_dict()) for trade in result["items"]],
        total=result["total"],
        limit=result["limit"],
        offset=result["offset"],
    )


@trades_router.get("/stats", response_model=TradeStatsResponse)
async def get_stats(
    symbol: str | None = Query(None, description="Filter by symbol"),
    db: AsyncSession = Depends(get_session),
):
    """
    Получить статистику по сделкам.
    """
    service = TradeService(db)
    stats = await service.get_stats(symbol=symbol)

    return TradeStatsResponse(**stats)


@trades_router.get("/{trade_id}", response_model=TradeResponse)
async def get_trade(trade_id: str, db: AsyncSession = Depends(get_session)):
    """
    Получить сделку по ID.
    """
    service = TradeService(db)
    trade = await service.get_trade(trade_id)

    if not trade:
        raise HTTPException(status_code=404, detail=f"Trade {trade_id} not found")

    return TradeResponse(**trade.to_dict())
