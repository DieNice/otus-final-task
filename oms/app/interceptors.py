import time

import grpc
import jwt
from grpc.aio import ServerInterceptor
from loguru import logger

from app.config import config


class AuthInterceptor(ServerInterceptor):
    """JWT проверка для всех методов кроме внутренних."""

    async def intercept(self, method, request_or_iterator, context, method_kwargs):
        # Исключения (методы, которые не требуют авторизации)
        EXCLUDED_METHODS = ["SubscribeOrders"]  # TODO: добавить

        if method.name.split("/")[-1] not in EXCLUDED_METHODS:
            metadata = dict(context.invocation_metadata())
            auth_header = metadata.get("authorization")

            if not auth_header:
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Missing token")
                return

            try:
                token = auth_header.replace("Bearer ", "")
                payload = jwt.decode(
                    token, config.secret_key, algorithms=[config.algorithm]
                )
                # Добавляем user_id в контекст
                context.user_id = payload.get("sub")
            except jwt.ExpiredSignatureError:
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Token expired")
            except jwt.InvalidTokenError:
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid token")

        return await method(request_or_iterator, context, **method_kwargs)


class LoggingInterceptor(ServerInterceptor):
    """Логирование всех gRPC запросов."""

    async def intercept(self, method, request_or_iterator, context, method_kwargs):
        start_time = time.time()
        method_name = method.name.split("/")[-1]

        logger.info(
            "gRPC request started",
            method=method_name,
            user_id=getattr(context, "user_id", None),
        )

        try:
            response = await method(request_or_iterator, context, **method_kwargs)
            duration = time.time() - start_time
            logger.info(
                "gRPC request completed",
                method=method_name,
                duration_ms=duration * 1000,
            )
            return response
        except Exception as e:
            duration = time.time() - start_time
            logger.error(
                "gRPC request failed",
                method=method_name,
                duration_ms=duration * 1000,
                error=str(e),
            )
            raise


class ErrorHandlingInterceptor(ServerInterceptor):
    """Обработка ошибок и преобразование в gRPC статусы."""

    async def intercept(self, method, request_or_iterator, context, method_kwargs):
        try:
            return await method(request_or_iterator, context, **method_kwargs)
        except ValueError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        except PermissionError as e:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, str(e))
        except TimeoutError as e:
            await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, str(e))
        except Exception as e:
            logger.error(f"Unhandled error: {e}")
            await context.abort(grpc.StatusCode.INTERNAL, "Internal server error")


class MetricsInterceptor(ServerInterceptor):
    """Prometheus метрики для gRPC запросов."""

    def __init__(self):
        from prometheus_client import Counter, Histogram

        self.request_counter = Counter(
            "grpc_requests_total", "Total gRPC requests", ["method", "status"]
        )
        self.request_duration = Histogram(
            "grpc_request_duration_seconds", "gRPC request duration", ["method"]
        )

    async def intercept(self, method, request_or_iterator, context, method_kwargs):
        method_name = method.name.split("/")[-1]
        start_time = time.time()

        try:
            response = await method(request_or_iterator, context, **method_kwargs)
            duration = time.time() - start_time
            self.request_counter.labels(method=method_name, status="success").inc()
            self.request_duration.labels(method=method_name).observe(duration)
            return response
        except Exception as e:
            duration = time.time() - start_time
            self.request_counter.labels(method=method_name, status="error").inc()
            self.request_duration.labels(method=method_name).observe(duration)
            raise
