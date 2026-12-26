"""Async SQLAlchemy engine, session factory, and Neon/Postgres URL normalization."""

from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.core.config import get_settings


class Base(DeclarativeBase):
    """Declarative base for ORM models."""


def normalize_database_url(raw_url: str) -> tuple[str, dict[str, Any]]:
    """Convert standard Postgres/Neon URLs to asyncpg format with SSL connect_args."""
    url = raw_url.strip()
    if url.startswith("postgres://"):
        url = "postgresql+asyncpg://" + url[len("postgres://") :]
    elif url.startswith("postgresql://") and "+asyncpg" not in url:
        url = "postgresql+asyncpg://" + url[len("postgresql://") :]

    parsed = urlparse(url)
    query = parse_qs(parsed.query, keep_blank_values=True)
    connect_args: dict[str, Any] = {}

    sslmode = query.pop("sslmode", [None])[0]
    query.pop("channel_binding", None)
    if sslmode and sslmode.lower() in {"require", "verify-ca", "verify-full"}:
        connect_args["ssl"] = "require"

    clean_query = urlencode(
        [(k, v) for k, vals in query.items() for v in vals],
        doseq=True,
    )
    normalized = urlunparse(parsed._replace(query=clean_query))
    return normalized, connect_args


_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def get_engine() -> AsyncEngine:
    """Return lazily initialized async SQLAlchemy engine."""
    global _engine
    if _engine is None:
        settings = get_settings()
        db_url, connect_args = normalize_database_url(settings.database_url)
        _engine = create_async_engine(
            db_url,
            connect_args=connect_args,
            pool_pre_ping=False,
            pool_size=30,
            max_overflow=45,
            pool_timeout=20,
            pool_recycle=180,
        )
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return lazily initialized async session maker."""
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            bind=get_engine(),
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )
    return _session_factory


async def dispose_engine() -> None:
    """Dispose the SQLAlchemy engine pool on shutdown."""
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
    _engine = None
    _session_factory = None


async def get_db() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency providing an async database session."""
    factory = get_session_factory()
    async with factory() as session:
        yield session
