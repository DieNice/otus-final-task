import time
from collections.abc import Awaitable, Callable

import grpc
from grpc import HandlerCallDetails
from grpc.aio import ServerInterceptor
from jose import JWTError, jwt
from loguru import logger

from app.config import config


class AuthInterceptor(ServerInterceptor):
    """JWT interceptor with proper context propagation."""

    EXCLUDED_METHODS = ("SubscribeOrders",)

    async def intercept_service(
        self,
        continuation: Callable[[HandlerCallDetails], Awaitable],
        handler_call_details: HandlerCallDetails,
    ):
        """Intercept gRPC calls and validate JWT tokens."""

        method_name = handler_call_details.method.split("/")[-1]

        # Skip authentication for excluded methods
        if method_name in self.EXCLUDED_METHODS:
            return await continuation(handler_call_details)

        # Get original handler
        original_handler = await continuation(handler_call_details)

        if original_handler is None:
            return None

        # Parse metadata
        metadata = dict(handler_call_details.invocation_metadata or {})
        auth_header = metadata.get("authorization")

        # Validate token
        if not auth_header:
            logger.warning(f"Missing authorization header for method: {method_name}")
            return self._create_error_handler(
                original_handler, "Missing authorization header"
            )

        try:
            token = auth_header.replace("Bearer ", "").strip()
            if not token:
                raise JWTError("Empty token")

            payload = jwt.decode(
                token, config.secret_key, algorithms=[config.algorithm]
            )

            user_id = payload.get("sub")
            if not user_id:
                logger.warning(f"Token missing 'sub' claim for method: {method_name}")
                return self._create_error_handler(
                    original_handler, "Invalid token claims"
                )

            logger.debug(f"User {user_id} authenticated for method: {method_name}")

            # Return handler with authentication
            return self._create_authenticated_handler(original_handler, user_id)

        except jwt.ExpiredSignatureError:
            logger.warning(f"Token expired for method: {method_name}")
            return self._create_error_handler(original_handler, "Token has expired")

        except JWTError as e:
            logger.warning(f"Invalid token for method {method_name}: {e}")
            return self._create_error_handler(original_handler, "Invalid token")
        except Exception as e:
            logger.error(
                f"Unexpected error during authentication for {method_name}: {e}"
            )
            return self._create_error_handler(original_handler, "Authentication error")

    def _create_authenticated_handler(self, original_handler, user_id: str):
        """Create handler that injects user_id into context."""

        async def auth_handler(request, context):
            # Also add to trailing metadata for debugging
            await context.set_trailing_metadata((("user-id", user_id),))

            # Call original handler based on type
            if original_handler.unary_unary:
                return await original_handler.unary_unary(request, context)
            elif original_handler.unary_stream:
                return original_handler.unary_stream(request, context)
            elif original_handler.stream_unary:
                return await original_handler.stream_unary(request, context)
            elif original_handler.stream_stream:
                return original_handler.stream_stream(request, context)
            else:
                return None

        # Return a callable that acts like RpcMethodHandler
        # In newer gRPC, we just need to return the handler function
        # wrapped in a way that preserves the original handler's attributes
        return self._wrap_handler(original_handler, auth_handler)

    def _create_error_handler(self, original_handler, error_message: str):
        """Create handler that returns an error."""

        async def error_handler(request, context):
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, error_message)
            return None

        return self._wrap_handler(original_handler, error_handler)

    def _wrap_handler(self, original_handler, new_handler_func):
        """
        Wrap the original handler preserving its structure.
        In newer gRPC, we can return a simple object with the right attributes.
        """

        # Simple approach - return a handler with the new function
        # and keep all other attributes from original
        class WrappedHandler:
            def __init__(self):
                self.request_streaming = original_handler.request_streaming
                self.response_streaming = original_handler.response_streaming
                self.request_deserializer = original_handler.request_deserializer
                self.response_serializer = original_handler.response_serializer

                # Set the appropriate handler based on original type
                if original_handler.unary_unary:
                    self.unary_unary = new_handler_func
                    self.unary_stream = None
                    self.stream_unary = None
                    self.stream_stream = None
                elif original_handler.unary_stream:
                    self.unary_unary = None
                    self.unary_stream = new_handler_func
                    self.stream_unary = None
                    self.stream_stream = None
                elif original_handler.stream_unary:
                    self.unary_unary = None
                    self.unary_stream = None
                    self.stream_unary = new_handler_func
                    self.stream_stream = None
                elif original_handler.stream_stream:
                    self.unary_unary = None
                    self.unary_stream = None
                    self.stream_unary = None
                    self.stream_stream = new_handler_func
                else:
                    # Fallback
                    self.unary_unary = None
                    self.unary_stream = None
                    self.stream_unary = None
                    self.stream_stream = None

        return WrappedHandler()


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
