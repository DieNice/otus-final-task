# Order Book Service (OBS)

## Описание
**Order Book Service (OBS)** — микросервис для обработки торговых заявок и управления стаканом заявок (order book). Сервис реализует алгоритм матчинга (сопоставления) заявок и публикует события о совершенных сделках.

### Ключевые особенности
- **Только матчинг заявок** — сервис НЕ взаимодействует с OMS и Account Service
- **Подписка на события Kafka** — слушает `order.created` и `order.cancelled`
- **Публикация событий** — отправляет `trade.executed` и `trade.failed`
- **Управление стаканом** — хранение и обновление заявок через Redis
- **Асинхронная обработка** — на базе FastStream и Kafka

```mermaid
sequenceDiagram
    participant Kafka
    participant OBS
    participant Redis
    
    Kafka->>OBS: OrderCancelledEvent
    OBS->>OBS: Извлечение данных заявки
    OBS->>Redis: remove_order(order_id, symbol, side)
    alt Заявка найдена
        Redis-->>OBS: True (удалено)
        OBS->>OBS: Логирование успеха
    else Заявка не найдена
        Redis-->>OBS: False (не найдено)
        OBS->>OBS: Логирование предупреждения
    end

```


## События
### Входящие события


| Событие | Топик | Направление | Описание |
|---------|-------|-------------|----------|
| OrderCreatedEvent | order.created | Входящее | Событие создания новой заявки. Содержит всю информацию о заявке: ID, пользователь, символ, направление, тип, цена, количество |
| OrderCancelledEvent | order.cancelled | Входящее | Событие отмены существующей заявки. Содержит ID заявки, пользователя, символ и причину отмены |


#### OrderCreatedEvent
Событие создания заявки, получаемое из Kafka.

| Поле | Тип | Обязательное | По умолчанию | Описание |
|------|-----|--------------|--------------|----------|
| order_id | str | ✅ | - | Уникальный ID заявки |
| user_id | str | ✅ | - | ID пользователя, создавшего заявку |
| symbol | str | ✅ | - | Торговая пара (например, BTC/USD) |
| side | str | ✅ | - | Направление заявки: BUY или SELL |
| order_type | str | ✅ | LIMIT | Тип заявки: LIMIT или MARKET |
| price | float | ❌ | None | Цена заявки (обязательно для LIMIT) |
| quantity | float | ✅ | 0.0 | Количество в базовой валюте |
| timestamp | str | ✅ | - | Время создания заявки в формате ISO 8601 |

Пример сообщения:

```json
{
  "order_id": "ord_123456",
  "user_id": "user_001",
  "symbol": "BTC/USD",
  "side": "BUY",
  "order_type": "LIMIT",
  "price": 50000.0,
  "quantity": 0.1,
  "timestamp": "2024-01-15T10:30:00.000Z"
}
```

#### OrderCancelledEvent
Событие отмены заявки.

| Поле | Тип | Обязательное | По умолчанию | Описание |
|------|-----|--------------|--------------|----------|
| order_id | str | ✅ | - | ID отменяемой заявки |
| user_id | str | ✅ | - | ID пользователя, отменившего заявку |
| symbol | str | ✅ | - | Торговая пара заявки |
| side | str | ✅ | UNKNOWN | Направление заявки (BUY/SELL/UNKNOWN) |
| reason | str | ❌ | "User cancelled" | Причина отмены заявки |
| timestamp | str | ✅ | - | Время отмены в формате ISO 8601 |
Пример сообщения:

```json
{
  "order_id": "ord_123456",
  "user_id": "user_001",
  "symbol": "BTC/USD",
  "side": "BUY",
  "reason": "User cancelled",
  "timestamp": "2024-01-15T10:35:00.000Z"
}
```

### Исходящие события


| Событие | Топик | Направление | Описание |
|---------|-------|-------------|----------|
| TradeExecutedEvent | trade.executed | Исходящее | Событие о совершенной сделке. Содержит полную информацию о сделке: ID, заявки, участники, цена, объем, остатки, статусы |
| TradeFailedEvent | trade.failed | Исходящее | Событие о проваленной сделке. Содержит информацию об ошибке при обработке заявки |

#### TradeExecutedEvent
Событие о совершенной сделке, публикуемое в Kafka.


| Поле | Тип | Обязательное | Описание |
|------|-----|--------------|----------|
| trade_id | str | ✅ | Уникальный ID сделки |
| buy_order_id | str | ✅ | ID заявки покупателя |
| sell_order_id | str | ✅ | ID заявки продавца |
| buyer_id | str | ✅ | ID пользователя-покупателя |
| seller_id | str | ✅ | ID пользователя-продавца |
| symbol | str | ✅ | Торговая пара сделки |
| price | float | ✅ | Цена исполнения сделки |
| quantity | float | ✅ | Объем сделки в базовой валюте |
| buy_filled_quantity | float | ✅ | Исполненный объем заявки покупателя |
| sell_filled_quantity | float | ✅ | Исполненный объем заявки продавца |
| buy_remaining | float | ✅ | Остаток неисполненного объема покупателя |
| sell_remaining | float | ✅ | Остаток неисполненного объема продавца |
| buy_order_status | str | ✅ | Статус заявки покупателя после сделки |
| sell_order_status | str | ✅ | Статус заявки продавца после сделки |
| buy_original_quantity | float | ✅ | Исходный объем заявки покупателя |
| sell_original_quantity | float | ✅ | Исходный объем заявки продавца |
| timestamp | str | ✅ | Время совершения сделки в формате ISO 8601 |
Пример сообщения:

```json
{
  "trade_id": "tr_123456",
  "buy_order_id": "ord_001",
  "sell_order_id": "ord_002",
  "buyer_id": "user_001",
  "seller_id": "user_002",
  "symbol": "BTC/USD",
  "price": 50000.0,
  "quantity": 0.1,
  "buy_filled_quantity": 0.1,
  "sell_filled_quantity": 0.1,
  "buy_remaining": 0.0,
  "sell_remaining": 0.0,
  "buy_order_status": "FILLED",
  "sell_order_status": "FILLED",
  "buy_original_quantity": 0.1,
  "sell_original_quantity": 0.1,
  "timestamp": "2024-01-15T10:30:00.000Z"
}
```
Возможные статусы заявок:

| Статус | Описание |
|--------|----------|
| OPEN | Заявка активна и находится в стакане |
| PARTIALLY_FILLED | Заявка частично исполнена, остаток активен |
| FILLED | Заявка полностью исполнена |
| CANCELLED | Заявка отменена |


#### TradeFailedEvent
Событие о проваленной сделке.

| Поле | Тип | Обязательное | Описание |
|------|-----|--------------|----------|
| trade_id | str | ❌ | ID сделки (если известен на момент ошибки) |
| order_id | str | ❌ | ID заявки, вызвавшей ошибку |
| symbol | str | ❌ | Торговая пара заявки |
| reason | str | ❌ | Текст причины ошибки |
| buy_order_id | str | ❌ | ID заявки покупателя (если известен) |
| sell_order_id | str | ❌ | ID заявки продавца (если известен) |
| timestamp | str | ✅ | Время возникновения ошибки в формате ISO 8601 |
Пример сообщения:

```json
{
  "trade_id": null,
  "order_id": "ord_123456",
  "symbol": "BTC/USD",
  "reason": "Insufficient balance for order execution",
  "buy_order_id": null,
  "sell_order_id": null,
  "timestamp": "2024-01-15T10:30:00.000Z"
}
```