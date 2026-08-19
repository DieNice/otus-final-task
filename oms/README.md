# Order Service API

## Описание
**Order Service** — микросервис для управления торговыми заявками, предоставляющий gRPC API для создания, отмены, получения и отслеживания ордеров.

Сервис поддерживает:
- Создание лимитных и рыночных заявок
- Отмена активных заявок
- Получение информации о заявках с пагинацией
- Стриминг обновлений статуса заявок (Long Polling)
- Интеграцию с Execution Service для обновления статусов

## Содержание
- [Order Service API](#order-service-api)
  - [Описание](#описание)
  - [Содержание](#содержание)
  - [Требования](#требования)
  - [Установка](#установка)
    - [Установка зависимостей](#установка-зависимостей)
  - [Структура сервиса](#структура-сервиса)

## Требования
- Python 3.12+
- grpcio >= 1.54.0
- grpcio-tools >= 1.54.0
- protoc (Protocol Buffers compiler)

## Установка

### Установка зависимостей
```bash
pip install grpcio grpcio-tools
```

```
python -m grpc_tools.protoc \
    -I ./protobufs \
    --python_out=./oms \
    --grpc_python_out=./oms \
    ./protobufs/oms.proto
```


## Структура сервиса

```
service OrderService {
    rpc CreateOrder(CreateOrderRequest) returns (CreateOrderResponse);
    rpc CancelOrder(CancelOrderRequest) returns (CancelOrderResponse);
    rpc GetOrder(GetOrderRequest) returns (GetOrderResponse);
    rpc ListOrders(ListOrdersRequest) returns (ListOrdersResponse);
    rpc UpdateOrderStatus(UpdateOrderStatusRequest) returns (google.protobuf.Empty);
    rpc SubscribeOrders(SubscribeOrdersRequest) returns (stream OrderEvent);
}
```