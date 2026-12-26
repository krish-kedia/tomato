"""Realtime order tracking payload builder, Redis Pub/Sub publisher, and SSE generator."""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from typing import Any

import redis.asyncio as aioredis
import structlog
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.core.redis_client import get_redis
from app.db.models import Order, utcnow
from app.services.geo import compute_eta_seconds, get_rider_live_state


def tracking_channel(order_id: str) -> str:
    return f"order:track:{order_id}"


def build_tracking_payload(
    *,
    order_id: str,
    status: str,
    payment_status: str,
    pickup_lat: float,
    pickup_lng: float,
    delivery_lat: float,
    delivery_lng: float,
    rider_id: str | None = None,
    rider_state: dict[str, Any] | None = None,
    delivery_offering: float | None = None,
    boost_applied: bool = False,
) -> dict[str, Any]:
    """Build consistent tracking snapshot/update JSON including dynamic ETA."""
    rider_lat = float(rider_state["lat"]) if rider_state and "lat" in rider_state else None
    rider_lng = float(rider_state["lng"]) if rider_state and "lng" in rider_state else None
    speed_kmh = (
        float(rider_state["speed_kmh"])
        if rider_state and rider_state.get("speed_kmh") is not None
        else None
    )

    eta_seconds = compute_eta_seconds(
        status=status,
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
        delivery_lat=delivery_lat,
        delivery_lng=delivery_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        speed_kmh=speed_kmh,
    )

    return {
        "order_id": order_id,
        "status": status,
        "payment_status": payment_status,
        "rider_id": rider_id,
        "rider_location": (
            {"lat": rider_lat, "lng": rider_lng}
            if rider_lat is not None and rider_lng is not None
            else None
        ),
        "eta_seconds": eta_seconds,
        "eta_minutes": round(eta_seconds / 60.0, 1) if eta_seconds is not None else None,
        "delivery_offering": delivery_offering,
        "boost_applied": boost_applied,
        "updated_at": utcnow().isoformat(),
    }


async def publish_order_tracking(
    redis: aioredis.Redis,
    payload: dict[str, Any],
) -> None:
    """Broadcast a live tracking update over Redis Pub/Sub."""
    order_id = str(payload["order_id"])
    await redis.publish(tracking_channel(order_id), json.dumps(payload))


async def publish_order_snapshot(redis: aioredis.Redis, order: Order) -> None:
    """Build and publish a tracking update directly from an ORM Order instance."""
    rider_state = None
    if order.rider_id:
        rider_state = await get_rider_live_state(redis, order.rider_id)
    payload = build_tracking_payload(
        order_id=order.id,
        status=order.status,
        payment_status=order.payment_status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
        rider_id=order.rider_id,
        rider_state=rider_state,
        delivery_offering=float(order.delivery_offering),
        boost_applied=order.boost_applied,
    )
    await publish_order_tracking(redis, payload)


def _format_sse(event: str, data: dict[str, Any], event_id: str | None = None) -> str:
    lines: list[str] = []
    if event_id:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event}")
    lines.append(f"data: {json.dumps(data)}")
    return "\n".join(lines) + "\n\n"


async def stream_order_tracking(
    order_id: str,
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[str]:
    """Yield SSE frames for an order: initial snapshot, live Pub/Sub updates, keepalives."""
    settings = get_settings()
    redis = get_redis()

    yield "retry: 1000\n\n"

    pubsub = redis.pubsub()
    await pubsub.subscribe(tracking_channel(order_id))
    started = time.monotonic()
    last_ping = started
    seq = 1
    try:
        async with session_factory() as db:
            order = await db.get(Order, order_id)
            if order is None:
                yield _format_sse("error", {"code": "ORDER_NOT_FOUND", "order_id": order_id})
                return
            rider_state = (
                await get_rider_live_state(redis, order.rider_id) if order.rider_id else None
            )
            snapshot = build_tracking_payload(
                order_id=order.id,
                status=order.status,
                payment_status=order.payment_status,
                pickup_lat=order.pickup_lat,
                pickup_lng=order.pickup_lng,
                delivery_lat=order.delivery_lat,
                delivery_lng=order.delivery_lng,
                rider_id=order.rider_id,
                rider_state=rider_state,
                delivery_offering=float(order.delivery_offering),
                boost_applied=order.boost_applied,
            )

        yield _format_sse("snapshot", snapshot, event_id=f"{order_id}-0")
        if snapshot["status"] in {"DELIVERED", "CANCELLED"}:
            yield _format_sse("terminal", snapshot)
            return

        while True:
            elapsed = time.monotonic() - started
            if elapsed >= settings.sse_max_connection_seconds:
                yield _format_sse("reconnect", {"order_id": order_id, "reason": "stream_refresh"})
                return

            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            now = time.monotonic()
            if message and message.get("type") == "message":
                raw = message.get("data")
                try:
                    data = json.loads(raw) if isinstance(raw, str) else raw
                except Exception:
                    data = {"order_id": order_id, "raw": str(raw)}
                yield _format_sse("update", data, event_id=f"{order_id}-{seq}")
                seq += 1
                last_ping = now
                if isinstance(data, dict) and data.get("status") in {"DELIVERED", "CANCELLED"}:
                    yield _format_sse("terminal", data)
                    return
            elif now - last_ping >= 15.0:
                yield ": keepalive\n\n"
                last_ping = now
            else:
                await asyncio.sleep(0.05)
    finally:
        try:
            await pubsub.unsubscribe(tracking_channel(order_id))
            await pubsub.aclose()
        except Exception as exc:
            structlog.get_logger(__name__).debug("sse_pubsub_close_skipped", error=str(exc))
