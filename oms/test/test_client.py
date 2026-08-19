import asyncio

import grpc
from app.oms_grpc import oms_pb2, oms_pb2_grpc
from loguru import logger


class OMSClient:
    def __init__(self, host="localhost", port=50051):
        self.channel = grpc.aio.insecure_channel(f"{host}:{port}")
        self.stub = oms_pb2_grpc.OrderServiceStub(self.channel)

    async def create_order(
        self,
        user_id: str,
        symbol: str,
        side: str,
        order_type: str,
        idempotency_key: str,
        price: float | None = None,
        quantity: float = 1.0,
    ):
        request = oms_pb2.CreateOrderRequest(
            user_id=user_id,
            symbol=symbol,
            side=side,
            order_type=order_type,
            price=price,
            quantity=quantity,
            idempotency_key=idempotency_key,
        )

        # Добавляем JWT в metadata
        jwt_token = "Hello mothefucker"
        metadata = [("authorization", f"Bearer {jwt_token}")]

        response = await self.stub.CreateOrder(
            request, metadata=metadata, timeout=600.0
        )
        logger.info(response)
        return response

    async def list_orders(
        self, user_id: str, status: str = None, limit: int = 100, offset: int = 0
    ):
        request = oms_pb2.ListOrdersRequest(user_id=user_id, limit=limit, offset=offset)
        if status:
            request.status = status
        jwt_token = "Hello motherfucker"
        metadata = [("authorization", f"Bearer {jwt_token}")]
        response = await self.stub.ListOrders(request, metadata=metadata, timeout=5.0)
        return response


# Использование
async def main():
    client = OMSClient(host="10.104.21.251", port=80)
    order = await client.create_order(
        user_id="550e8400-e29b-41d4-a716-446655440000",
        symbol="AAPL",
        side="BUY",
        order_type="LIMIT",
        price=150.50,
        quantity=10,
        idempotency_key="550e8400-e29b-41d4-a716-446655440000",
    )
    print(order)


if __name__ == "__main__":
    asyncio.run(main())
