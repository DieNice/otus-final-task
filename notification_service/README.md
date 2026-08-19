# Notification Service

## Описание
**Notification Service** — микросервис для отправки уведомлений пользователям о событиях в торговой системе. Сервис получает события финализации сделок (`trade.finalized`) и отправляет уведомления через различные каналы (email, push, SMS, webhook).

На самом деле сохраняет в БД

### Ключевые особенности
- **Мультиканальная доставка** — поддержка email, push-уведомлений, SMS и webhook
- **Асинхронная обработка** — на базе FastStream и Kafka
- **Шаблонизация сообщений** — гибкие шаблоны для разных типов событий
- **Очередь уведомлений** — гарантия доставки с повторными попытками
- **Транзакционность** — атомарная обработка и логирование

## События

### Входящие события

| Событие | Топик | Направление | Описание |
|---------|-------|-------------|----------|
| TradeFinalizedEvent | trade.finalized | Входящее | Событие об успешной финализации сделки. Триггерит отправку уведомлений участникам сделки |

#### TradeFinalizedEvent
Событие финализации сделки, получаемое из Kafka.

| Поле | Тип | Обязательное | Описание |
|------|-----|--------------|----------|
| trade_id | str | ✅ | Уникальный ID сделки |
| symbol | str | ✅ | Торговая пара |
| buyer_id | str | ✅ | ID покупателя |
| seller_id | str | ✅ | ID продавца |
| price | float | ✅ | Цена исполнения |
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


## API Endpoints

### GET /api/v1/notifications

Получить список уведомлений с фильтрацией и пагинацией.


| Параметр | Тип | Обязательный | Описание |
|----------|-----|--------------|----------|
| user_id | str | ❌ | Фильтр по ID пользователя |
| trade_id | str | ❌ | Фильтр по ID сделки |
| channel | str | ❌ | Фильтр по каналу (email/push/sms) |
| status | str | ❌ | Фильтр по статусу (sent/failed/pending) |
| from_date | str | ❌ | Начало периода (ISO формат) |
| to_date | str | ❌ | Конец периода (ISO формат) |
| limit | int | ❌ | Количество записей (по умолчанию 100, макс 1000) |
| offset | int | ❌ | Смещение для пагинации (по умолчанию 0) |
Пример запроса:

```bash
curl "http://localhost:8000/api/v1/notifications?user_id=user_001&limit=10"
Пример ответа:

json
{
  "items": [
    {
      "id": "notif_001",
      "user_id": "user_001",
      "trade_id": "tr_123456",
      "channel": "email",
      "subject": "Trade Executed: BTC/USD",
      "content": "Your trade has been executed...",
      "status": "sent",
      "created_at": "2024-01-15T10:30:05Z",
      "sent_at": "2024-01-15T10:30:06Z"
    }
  ],
  "total": 1,
  "limit": 10,
  "offset": 0
}
```

### GET /api/v1/notifications/stats
Получить статистику по уведомлениям.


| Параметр | Тип | Обязательный | Описание |
|----------|-----|--------------|----------|
| user_id | str | ❌ | Фильтр по ID пользователя |
| from_date | str | ❌ | Начало периода (ISO формат) |
| to_date | str | ❌ | Конец периода (ISO формат) |
Пример запроса:

```bash
curl "http://localhost:8000/api/v1/notifications/stats?user_id=user_001"
Пример ответа:

json
{
  "total_sent": 150,
  "total_failed": 5,
  "by_channel": {
    "email": 100,
    "push": 45,
    "sms": 10
  },
  "by_status": {
    "sent": 145,
    "failed": 5,
    "pending": 5
  }
}
```

### GET /api/v1/notifications/{notification_id}
Получить уведомление по ID.

Пример запроса:
```bash
curl "http://localhost:8000/api/v1/notifications/notif_001"
Пример ответа:

json
{
  "id": "notif_001",
  "user_id": "user_001",
  "trade_id": "tr_123456",
  "channel": "email",
  "subject": "Trade Executed: BTC/USD",
  "content": "Your trade has been executed...",
  "status": "sent",
  "created_at": "2024-01-15T10:30:05Z",
  "sent_at": "2024-01-15T10:30:06Z",
  "error_message": null
}
```
Коды ответов:

| Код | Описание |
|-----|----------|
| 200 | Успешный запрос |
| 404 | Уведомление не найдено |
| 500 | Внутренняя ошибка сервера |

### POST /api/v1/notifications/resend
Повторно отправить уведомление.

Тело запроса:

```json
{
  "notification_id": "notif_001",
  "channel": "email"
}
```
Пример ответа:

```json
{
  "success": true,
  "message": "Notification resent successfully",
  "notification_id": "notif_001"
}
```