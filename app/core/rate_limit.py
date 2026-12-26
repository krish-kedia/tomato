"""Redis sliding-window rate limiting middleware."""

import time
from uuid import uuid4

import structlog
from fastapi import Request, status
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import Response

from app.core.config import get_settings
from app.core.errors import error_json_response
from app.core.redis_client import get_redis
from app.core.security import decode_access_token, get_client_ip

SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local current = redis.call('ZCARD', key)
if current >= limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_after = 1
    if oldest[2] then
        retry_after = math.max(1, math.ceil((tonumber(oldest[2]) + window) - now))
    end
    return {0, 0, retry_after}
end
redis.call('ZADD', key, now, member)
redis.call('EXPIRE', key, math.ceil(window) + 5)
return {1, limit - current - 1, 0}
"""

EXEMPT_PATHS = frozenset({"/", "/health", "/docs", "/redoc", "/openapi.json"})


def _bucket_for_path(path: str) -> tuple[str, int, int]:
    """Return (bucket_name, max_requests, window_seconds) for a request path."""
    if path.startswith("/api/riders/") and path.endswith("/location"):
        return ("rider_loc", 120, 60)
    if path.startswith("/api/support/"):
        return ("ai_support", 40, 60)
    if path.startswith("/api/auth/"):
        return ("auth", 60, 60)
    return ("api", 240, 60)


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Actor- and IP-aware sliding-window rate limiter backed by Redis."""

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        settings = get_settings()
        path = request.url.path

        if (
            not settings.rate_limit_enabled
            or path in EXEMPT_PATHS
            or path.startswith("/api/eval/")
            or path == "/api/payments/webhook"
        ):
            return await call_next(request)

        subject = await self._resolve_subject(request)
        bucket, limit, window_sec = _bucket_for_path(path)
        key = f"rl:{bucket}:{subject}"

        remaining: int | None = None
        try:
            redis = get_redis()
            now = time.time()
            allowed, rem, retry_after = await redis.eval(
                SLIDING_WINDOW_LUA,
                1,
                key,
                str(now),
                str(window_sec),
                str(limit),
                f"{now}:{uuid4().hex[:8]}",
            )
            remaining = int(rem)
            if int(allowed) == 0:
                return error_json_response(
                    request=request,
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    code="RATE_LIMITED",
                    message=f"Rate limit exceeded for {bucket}; retry after {retry_after}s",
                    details={"limit": limit, "window_seconds": window_sec, "retry_after": int(retry_after)},
                    headers={
                        "Retry-After": str(retry_after),
                        "X-RateLimit-Limit": str(limit),
                        "X-RateLimit-Remaining": "0",
                    },
                )
        except Exception as exc:
            # Fail open if Redis is temporarily unavailable so transient cache hiccups don't block traffic.
            structlog.get_logger(__name__).debug("rate_limit_skipped", error=str(exc))
            remaining = None

        response = await call_next(request)
        if remaining is not None:
            response.headers["X-RateLimit-Limit"] = str(limit)
            response.headers["X-RateLimit-Remaining"] = str(remaining)
        return response

    async def _resolve_subject(self, request: Request) -> str:
        auth = request.headers.get("Authorization")
        if auth and auth.lower().startswith("bearer "):
            token = auth.split(" ", 1)[1].strip()
            try:
                actor = decode_access_token(token)
                return f"actor:{actor.id}"
            except Exception as exc:
                structlog.get_logger(__name__).debug("rate_limit_token_fallback", error=str(exc))
        return f"ip:{await get_client_ip(request)}"
