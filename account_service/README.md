# Account Service API

## Описание
**Account Service** — микросервис для управления счетами пользователей, предоставляющий gRPC API для выполнения финансовых операций. 

Сервис поддерживает:
- Резервирование, разблокировку и финализацию средств при сделках
- Пополнение и вывод средств
- Получение баланса и истории транзакций
- Проверку состояния сервиса

## Содержание
- [Account Service API](#account-service-api)
  - [Описание](#описание)
  - [Содержание](#содержание)
  - [Требования](#требования)
  - [Генерация кода](#генерация-кода)
  - [Структура сервиса](#структура-сервиса)

## Требования
- Python 3.12+
- protoc (Protocol Buffers compiler)

## Генерация кода

```bash
python -m grpc_tools.protoc \
    -I ./protobufs \
    --python_out=./account_service \
    --grpc_python_out=./account_service \
    ./protobufs/account.proto

```

## Структура сервиса

```
service AccountService {
    // Управление резервами
    rpc ReserveFunds (ReserveRequest) returns (ReserveResponse);
    rpc ReleaseFunds (ReleaseRequest) returns (ReleaseResponse);
    rpc FinalizeTrade (FinalizeRequest) returns (FinalizeResponse);
    
    // Управление балансом
    rpc GetBalance (BalanceRequest) returns (BalanceResponse);
    rpc GetBalancesBatch (BalancesBatchRequest) returns (BalancesBatchResponse);
    rpc Deposit (DepositRequest) returns (DepositResponse);
    rpc Withdraw (WithdrawRequest) returns (WithdrawResponse);
    
    // История и мониторинг
    rpc GetTransactionHistory (TransactionHistoryRequest) returns (TransactionHistoryResponse);
    rpc HealthCheck (HealthRequest) returns (HealthResponse);
}
```

