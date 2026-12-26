"""Shared async fixtures for live Postgres + Redis integration tests."""

import hashlib
import hmac
import json
import os
import time
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text

from app.core.config import get_settings
from app.core.redis_client import close_redis, get_redis
from app.db.session import Base, dispose_engine, get_engine, get_session_factory
from app.main import create_app


def sign_webhook_payload(payload: dict[str, Any], secret: str = "whsec_aiopen_r2_test", ts: int | None = None) -> tuple[bytes, str]:
    """Serialize payload and generate valid X-Signature header."""
    raw = json.dumps(payload, separators=(",", ":")).encode()
    t = ts or int(time.time())
    v1 = hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    return raw, f"t={t},v1={v1}"


@pytest_asyncio.fixture(scope="session")
async def infra_ready() -> AsyncIterator[None]:
    """Verify Postgres and Redis connectivity; skip integration tests if services aren't running."""
    os.environ.setdefault("ENABLE_EVAL_HOOKS", "true")
    os.environ.setdefault("QUEUE_BACKEND", "redis")
    os.environ.setdefault("RATE_LIMIT_ENABLED", "false")
    get_settings.cache_clear()

    try:
        engine = get_engine()
        async with engine.begin() as conn:
            await conn.execute(text("SELECT 1"))
            await conn.run_sync(Base.metadata.drop_all)
            await conn.run_sync(Base.metadata.create_all)
        redis = get_redis()
        await redis.ping()
    except Exception as exc:
        await close_redis()
        await dispose_engine()
        pytest.skip(f"Postgres/Redis required for integration tests: {exc}")

    yield

    await close_redis()
    await dispose_engine()


@pytest_asyncio.fixture
async def clean_state(infra_ready: None) -> AsyncIterator[None]:
    """Reset tables and Redis between integration tests."""
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE TABLE order_delay_logs, order_events, payment_events, "
                "idempotency_keys, dispatch_offers, order_items, orders, "
                "riders, menu_items, restaurants, users CASCADE"
            )
        )
    redis = get_redis()
    await redis.flushdb()
    yield


@pytest_asyncio.fixture
async def client(clean_state: None) -> AsyncIterator[httpx.AsyncClient]:
    """Provide an AsyncClient wired to the FastAPI app with active lifespan workers."""
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as ac:
            yield ac


@pytest_asyncio.fixture
async def db_session(clean_state: None):
    """Provide a direct AsyncSession for inspecting/backdating records in tests."""
    async with get_session_factory()() as session:
        yield session
