# Execution Service

## Описание
**Execution Service** — микросервис для финализации торговых сделок, обеспечивающий координацию между Order Book Service, Order Management System (OMS) и Account Service. Сервис обрабатывает события исполненных сделок, обновляет статусы заявок и балансы пользователей, гарантируя атомарность и консистентность данных.

### Ключевые особенности
- **Финализация сделок** — обновление статусов заявок в OMS и балансов в Account Service
- **Идемпотентность** — защита от повторной обработки одной сделки
- **Механизм ретраев** — автоматические повторные попытки с ограничением
- **Dead Letter Queue (DLQ)** — отправка проблемных событий в отдельный топик
- **Асинхронная обработка** — на базе FastStream и Kafka
- **Транзакционность** — гарантия согласованности между сервисами

## События
### Входящие события

| Событие | Топик | Направление | Описание |
|---------|-------|-------------|----------|
| TradeExecutedEvent | trade.executed | Входящее | Событие об исполнении сделки от Order Book Service. Содержит полную информацию о сделке и статусах заявок |

#### TradeExecutedEvent
Событие об исполнении сделки, получаемое из Kafka.

| Поле | Тип | Обязательное | Описание |
|------|-----|--------------|----------|
| trade_id | str | ✅ | Уникальный ID сделки |
| buy_order_id | str | ✅ | ID заявки покупателя |
| sell_order_id | str | ✅ | ID заявки продавца |
| buyer_id | str | ✅ | ID пользователя-покупателя |
| seller_id | str | ✅ | ID пользователя-продавца |
| symbol | str | ✅ | Торговая пара |
| price | float | ✅ | Цена исполнения |
| quantity | float | ✅ | Объем сделки |
| buy_filled_quantity | float | ✅ | Исполненный объем покупателя |
| sell_filled_quantity | float | ✅ | Исполненный объем продавца |
| buy_remaining | float | ✅ | Остаток покупателя |
| sell_remaining | float | ✅ | Остаток продавца |
| buy_order_status | str | ✅ | Статус заявки покупателя |
| sell_order_status | str | ✅ | Статус заявки продавца |
| buy_original_quantity | float | ✅ | Исходный объем покупателя |
| sell_original_quantity | float | ✅ | Исходный объем продавца |
| timestamp | str | ✅ | Время исполнения сделки |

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

### Исходящие события
таблица
| Событие | Топик | Направление | Описание |
|---------|-------|-------------|----------|
| TradeFinalizedEvent | trade.finalized | Исходящее | Событие об успешной финализации сделки. Публикуется после обновления всех сервисов |
| TradeFailedEvent | trade.failed | Исходящее | Событие о провале финализации сделки. Содержит причину ошибки |
| DLQ Event | trade.executed.dlq | Исходящее | Событие, отправляемое в Dead Letter Queue при превышении лимита ретраев |

#### TradeFinalizedEvent
Событие об успешной финализации сделки.

| Поле | Тип | Обязательное | Описание |
|------|-----|--------------|----------|
| trade_id | str | ✅ | ID сделки |
| symbol | str | ✅ | Торговая пара |
| buyer_id | str | ✅ | ID покупателя |
| seller_id | str | ✅ | ID продавца |
| price | float | ✅ | Цена сделки |
| quantity | float | ✅ | Объем сделки |
| buy_order_id | str | ✅ | ID заявки покупателя |
| sell_order_id | str | ✅ | ID заявки продавца |
| timestamp | str | ✅ | Время финализации |

Пример сообщения:

```json
{
  "trade_id": "tr_123456",
  "symbol": "BTC/USD",
  "buyer_id": "user_001",
  "seller_id": "user_002",
  "price": 50000.0,
  "quantity": 0.1,
  "buy_order_id": "ord_001",
  "sell_order_id": "ord_002",
  "timestamp": "2024-01-15T10:30:01.000Z"
}
```

#### TradeFailedEvent
Событие о провале финализации сделки.

| Поле | Тип | Обязательное | Описание |
|------|-----|--------------|----------|
| trade_id | str | ✅ | ID сделки |
| symbol | str | ✅ | Торговая пара |
| reason | str | ✅ | Причина ошибки |
| buy_order_id | str | ❌ | ID заявки покупателя (если известен) |
| sell_order_id | str | ❌ | ID заявки продавца (если известен) |
| timestamp | str | ✅ | Время ошибки |

Пример сообщения:

```json
{
  "trade_id": "tr_123456",
  "symbol": "BTC/USD",
  "reason": "Account Service finalization failed: Insufficient balance",
  "buy_order_id": "ord_001",
  "sell_order_id": "ord_002",
  "timestamp": "2024-01-15T10:30:01.000Z"
}
```


#### DLQ Event (Dead Letter Queue)
Событие, отправляемое в DLQ при превышении лимита ретраев.

| Поле | Тип | Обязательное | Описание |
|------|-----|--------------|----------|
| event | dict | ✅ | Исходное событие TradeExecutedEvent |
| error | str | ✅ | Описание ошибки |
| timestamp | str | ✅ | Время отправки в DLQ |
Пример сообщения:

```json
{
  "event": {
    "trade_id": "tr_123456",
    "buy_order_id": "ord_001",
    "sell_order_id": "ord_002",
    ...
  },
  "error": "Max retries exceeded: 3",
  "timestamp": "2024-01-15T10:35:00.000Z"
}
```


## Последовательность обработки

```mermaid
sequenceDiagram
    participant Kafka
    participant Execution
    participant Redis
    participant OMS
    participant Account
    
    Kafka->>Execution: TradeExecutedEvent
    
    Execution->>Redis: Проверка идемпотентности
    alt Уже обработано
        Redis-->>Execution: True
        Execution->>Execution: Пропуск обработки
    else Не обработано
        Execution->>Redis: Получение счетчика ретраев
        
        alt Превышен лимит
            Execution->>Kafka: Отправка в DLQ
        else Лимит не превышен
            Execution->>OMS: update_order_status(buy_order)
            Execution->>OMS: update_order_status(sell_order)
            
            alt Ошибка OMS
                Execution->>Redis: increment_retry_count()
                Execution->>Execution: Повторная попытка
            else Успешно
                Execution->>Account: finalize_trade()
                
                alt Ошибка Account
                    Execution->>Redis: increment_retry_count()
                    Execution->>Execution: Повторная попытка
                else Успешно
                    Execution->>Redis: mark_trade_processed()
                    Execution->>Redis: clear_retry_count()
                    Execution->>Kafka: TradeFinalizedEvent
                end
            end
        end
    end
```