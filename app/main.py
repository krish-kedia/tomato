"""FastAPI application entrypoint, lifespan management, routers, and OpenAPI docs at /docs."""

import asyncio
from contextlib import asynccontextmanager
from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text

from app.api import auth, eval, orders, payments, restaurants, riders, support
from app.core.config import get_settings
from app.core.errors import get_request_id, register_exception_handlers
from app.core.rate_limit import RateLimitMiddleware
from app.core.redis_client import close_redis, get_redis
from app.db.session import dispose_engine, get_session_factory
from app.services.queue_bus import resolve_queue_backend
from app.workers.local_worker import (
    run_delayed_scheduler_and_reaper,
    run_reaper_and_safety_net,
    run_stream_consumer,
)

logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage DB/Redis pools and start local Redis async workers when outside Vercel push mode."""
    stop_event = asyncio.Event()
    tasks: list[asyncio.Task[Any]] = []

    if resolve_queue_backend() == "redis":
        tasks.append(asyncio.create_task(run_stream_consumer(stop_event), name="dispatch-stream"))
        tasks.append(
            asyncio.create_task(
                run_delayed_scheduler_and_reaper(stop_event), name="dispatch-delayed"
            )
        )
        tasks.append(
            asyncio.create_task(
                run_reaper_and_safety_net(stop_event), name="dispatch-reaper-safety-net"
            )
        )
        logger.info("tomato_workers_started", backend="redis")
    else:
        logger.info("tomato_workers_external", backend=resolve_queue_backend())

    try:
        yield
    finally:
        stop_event.set()
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await close_redis()
        await dispose_engine()


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version="0.1.0",
        description=(
            "Tomato food delivery backend: idempotent orders, payment-gated workflow, "
            "Redis GEO rider pings, async broadcast dispatch with +20% 5-min boost, "
            "SSE live tracking, and Gemini AI support."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(RateLimitMiddleware)

    @app.middleware("http")
    async def attach_request_id(request: Request, call_next):
        rid = get_request_id(request)
        response = await call_next(request)
        response.headers["X-Request-Id"] = rid
        return response

    register_exception_handlers(app)

    app.include_router(auth.router)
    app.include_router(restaurants.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)
    app.include_router(eval.router)

    @app.get("/", tags=["Health"])
    async def root() -> dict[str, str]:
        return {"service": "tomato-api", "docs": "/docs", "health": "/health"}

    @app.get("/health", tags=["Health"])
    async def health() -> dict[str, Any]:
        db_ok = False
        redis_ok = False
        try:
            async with get_session_factory()() as db:
                await db.execute(text("SELECT 1"))
            db_ok = True
        except Exception:
            db_ok = False
        try:
            redis = get_redis()
            redis_ok = bool(await redis.ping())
        except Exception:
            redis_ok = False
        return {
            "status": "ok" if (db_ok and redis_ok) else "degraded",
            "database": db_ok,
            "redis": redis_ok,
            "queue_backend": resolve_queue_backend(),
            "eval_hooks_enabled": settings.enable_eval_hooks,
        }

    return app


app = create_app()
