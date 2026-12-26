"""Async broadcast dispatch engine: surge awareness, 2-order batching, +20% boost, atomic accept."""

import json
import math
from datetime import timedelta
from decimal import Decimal
from typing import Any

import redis.asyncio as aioredis
import structlog
from fastapi import status
from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import raiseload

from app.core.config import get_settings
from app.core.errors import AppError
from app.db.models import DispatchOffer, Order, OrderEvent, OrderItem, Rider, new_id, utcnow
from app.services.geo import (
    compute_eta_seconds,
    find_nearby_online_riders,
    get_rider_live_state,
    haversine_km,
    order_route_meta_key,
    rider_active_orders_key,
)
from app.services.orders import serialize_order
from app.services.queue_bus import enqueue_dispatch
from app.services.tracking import (
    build_tracking_payload,
    publish_order_snapshot,
    tracking_channel,
)

OFFER_TTL_SECONDS = 30
MAX_DISPATCH_WINDOW_SECONDS = 3600


def _check_batch_compatibility_from_anchor(
    *,
    rider: Rider,
    anchor: tuple[float, float, float, float] | None,
    candidate_order: Order,
) -> tuple[bool, bool]:
    """Return (is_eligible, is_batched) enforcing capacity and route compatibility."""
    if rider.active_orders_count >= rider.capacity:
        return False, False
    if rider.active_orders_count == 0 or anchor is None:
        return True, False

    a_plat, a_plng, a_dlat, a_dlng = anchor
    pickup_sep_km = haversine_km(
        a_plat,
        a_plng,
        candidate_order.pickup_lat,
        candidate_order.pickup_lng,
    )
    dropoff_sep_km = haversine_km(
        a_dlat,
        a_dlng,
        candidate_order.delivery_lat,
        candidate_order.delivery_lng,
    )
    max_pickup_sep = 2.5
    max_dropoff_sep = 4.5 if candidate_order.surge_multiplier > Decimal("1.00") else 3.5

    if pickup_sep_km <= max_pickup_sep and dropoff_sep_km <= max_dropoff_sep:
        return True, True
    return False, False


async def process_dispatch_job(
    *,
    db: AsyncSession,
    redis: aioredis.Redis,
    order_id: str,
    attempt: int = 1,
) -> dict[str, Any]:
    """Broadcast offers to all eligible nearby riders; boost +20% after 5 minutes unassigned."""
    settings = get_settings()
    now = utcnow()

    order = await db.scalar(
        select(Order).options(raiseload(Order.items)).where(Order.id == order_id).with_for_update()
    )
    if order is None or order.status != "READY" or order.rider_id is not None:
        if order is not None and order.rider_id is None:
            await db.execute(
                update(DispatchOffer)
                .where(DispatchOffer.order_id == order_id, DispatchOffer.status == "PENDING")
                .values(status="DISCARDED", updated_at=now)
            )
            await db.commit()
        return {"order_id": order_id, "action": "noop"}

    # Expire any prior wave offers whose 30s window has elapsed so a fresh wave issues new offer IDs.
    await db.execute(
        update(DispatchOffer)
        .where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.status == "PENDING",
            DispatchOffer.expires_at <= now,
        )
        .values(status="EXPIRED", updated_at=now)
    )

    ready_anchor = order.ready_at or order.created_at
    elapsed_sec = max(0.0, (now - ready_anchor).total_seconds())
    boost_triggered = False

    if elapsed_sec >= settings.dispatch_boost_after_seconds and not order.boost_applied:
        order.delivery_offering = (
            order.delivery_offering * Decimal(str(settings.dispatch_boost_multiplier))
        ).quantize(Decimal("0.01"))
        order.boost_applied = True
        boost_triggered = True
        db.add(
            OrderEvent(
                id=new_id(),
                order_id=order.id,
                event_type="DISPATCH_OFFER_BOOSTED",
                actor_role="system",
                actor_id="dispatch_worker",
                details={
                    "boost_percent": 20,
                    "new_delivery_offering": float(order.delivery_offering),
                    "elapsed_seconds": int(elapsed_sec),
                },
            )
        )

    radius_km = settings.dispatch_initial_radius_km
    if elapsed_sec >= settings.dispatch_boost_after_seconds:
        radius_km = max(settings.dispatch_max_radius_km, 25.0)
        max_wave_riders = 100
    elif elapsed_sec >= 60 or order.surge_multiplier > Decimal("1.00"):
        radius_km = settings.dispatch_max_radius_km
        max_wave_riders = 70 if elapsed_sec >= 30 else (35 if elapsed_sec >= 8 else 15)
    elif elapsed_sec >= 30:
        radius_km = min(settings.dispatch_max_radius_km, settings.dispatch_initial_radius_km * 2.0)
        max_wave_riders = 60
    elif elapsed_sec >= 8:
        max_wave_riders = 35
    else:
        max_wave_riders = 15

    nearby = await find_nearby_online_riders(
        redis,
        lat=order.pickup_lat,
        lng=order.pickup_lng,
        radius_km=radius_km,
    )

    candidate_ids = [rid for rid, _, _ in nearby]
    dist_map = {rid: dist for rid, dist, _ in nearby}

    offered_riders: list[str] = []
    if candidate_ids:
        riders = (
            await db.scalars(
                select(Rider).where(
                    Rider.id.in_(candidate_ids),
                    Rider.active_orders_count < Rider.capacity,
                )
            )
        ).all()
        rider_by_id = {r.id: r for r in riders}
        busy_ids = [r.id for r in riders if r.active_orders_count > 0]
        anchor_by_rider: dict[str, tuple[float, float, float, float]] = {}
        if busy_ids:
            busy_rows = (
                await db.execute(
                    select(
                        Order.rider_id,
                        Order.pickup_lat,
                        Order.pickup_lng,
                        Order.delivery_lat,
                        Order.delivery_lng,
                    ).where(
                        Order.rider_id.in_(busy_ids),
                        Order.status.in_(["READY", "PICKED_UP"]),
                    )
                )
            ).all()
            for r_id, plat, plng, dlat, dlng in busy_rows:
                if r_id and r_id not in anchor_by_rider:
                    anchor_by_rider[r_id] = (plat, plng, dlat, dlng)

        expires_at = now + timedelta(seconds=OFFER_TTL_SECONDS)
        offer_rows: list[dict[str, Any]] = []

        # Prioritize completely free riders over already-carrying riders while preserving nearest-first order.
        prioritized_ids = sorted(
            [rid for rid in candidate_ids if rid in rider_by_id],
            key=lambda rid: (
                0 if rider_by_id[rid].active_orders_count == 0 else 1,
                dist_map.get(rid, 999.0),
            ),
        )

        for rid in prioritized_ids:
            rider = rider_by_id[rid]
            eligible, is_batched = _check_batch_compatibility_from_anchor(
                rider=rider,
                anchor=anchor_by_rider.get(rider.id),
                candidate_order=order,
            )
            if not eligible:
                continue

            offer_rows.append(
                {
                    "id": new_id(),
                    "order_id": order.id,
                    "rider_id": rider.id,
                    "status": "PENDING",
                    "offered_amount": order.delivery_offering,
                    "is_batched": is_batched,
                    "distance_km": round(dist_map.get(rid, 0.0), 3),
                    "created_at": now,
                    "updated_at": now,
                    "expires_at": expires_at,
                }
            )
            offered_riders.append(rider.id)
            if len(offered_riders) >= max_wave_riders:
                break

        if offer_rows:
            upsert_stmt = pg_insert(DispatchOffer).values(offer_rows)
            if boost_triggered:
                upsert_stmt = upsert_stmt.on_conflict_do_update(
                    index_elements=["order_id", "rider_id"],
                    index_where=text("status = 'PENDING'"),
                    set_={
                        "offered_amount": upsert_stmt.excluded.offered_amount,
                        "is_batched": upsert_stmt.excluded.is_batched,
                        "distance_km": upsert_stmt.excluded.distance_km,
                        "updated_at": upsert_stmt.excluded.updated_at,
                    },
                )
            else:
                upsert_stmt = upsert_stmt.on_conflict_do_nothing(
                    index_elements=["order_id", "rider_id"],
                    index_where=text("status = 'PENDING'"),
                )
            await db.execute(upsert_stmt)

    await db.commit()

    if boost_triggered:
        try:
            await publish_order_snapshot(redis, order)
        except Exception as exc:
            structlog.get_logger(__name__).debug("dispatch_boost_sse_skipped", error=str(exc))

    # Top-up newly freed riders every ~9s without extending existing 30s offer TTLs,
    # and land right after 30s wave boundaries to expire stale offers and re-broadcast.
    if elapsed_sec < MAX_DISPATCH_WINDOW_SECONDS:
        wave_phase = elapsed_sec % (OFFER_TTL_SECONDS + 1)
        if wave_phase < 19.0:
            wave_delay = 9
        else:
            wave_delay = max(1, math.ceil((OFFER_TTL_SECONDS + 1) - wave_phase))
        if not order.boost_applied and elapsed_sec < settings.dispatch_boost_after_seconds:
            remaining_to_boost = max(1, int(settings.dispatch_boost_after_seconds - elapsed_sec) + 1)
            next_delay = min(wave_delay, remaining_to_boost)
        else:
            next_delay = wave_delay
        await enqueue_dispatch(
            order_id=order.id,
            reason="rebroadcast_or_boost",
            delay_seconds=next_delay,
            attempt=attempt + 1,
        )

    return {
        "order_id": order.id,
        "action": "broadcasted",
        "offers_active": len(offered_riders),
        "boost_applied": order.boost_applied,
        "delivery_offering": float(order.delivery_offering),
        "radius_km": radius_km,
    }


async def accept_offer_atomic(
    *,
    db: AsyncSession,
    redis: aioredis.Redis,
    rider_id: str,
    offer_id: str,
) -> dict[str, Any]:
    """Atomically accept a dispatch offer under strict PostgreSQL row-level locking."""
    now = utcnow()
    pre = (
        await db.execute(
            select(
                DispatchOffer.order_id,
                DispatchOffer.rider_id,
                DispatchOffer.status.label("offer_status"),
                DispatchOffer.expires_at,
                Order.status.label("order_status"),
                Order.rider_id.label("order_rider_id"),
                Rider.active_orders_count,
                Rider.capacity,
            )
            .join(Order, Order.id == DispatchOffer.order_id)
            .join(Rider, Rider.id == DispatchOffer.rider_id)
            .where(DispatchOffer.id == offer_id)
        )
    ).first()
    if pre is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="OFFER_NOT_FOUND",
            message=f"Offer '{offer_id}' was not found",
        )
    if pre.rider_id != rider_id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="OFFER_OWNERSHIP_MISMATCH",
            message="This offer does not belong to the specified rider",
        )
    if pre.order_status != "READY" or pre.order_rider_id is not None:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="ORDER_ALREADY_ASSIGNED",
            message="Order is no longer available for assignment",
            details={
                "order_status": pre.order_status,
                "assigned_rider_id": pre.order_rider_id,
            },
        )
    if pre.offer_status != "PENDING" or pre.expires_at <= now:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="OFFER_UNAVAILABLE",
            message="Offer is no longer pending or has expired",
            details={"offer_status": pre.offer_status},
        )
    if pre.active_orders_count >= pre.capacity:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="RIDER_CAPACITY_EXCEEDED",
            message="Rider has already reached maximum carry capacity",
            details={
                "active_orders_count": pre.active_orders_count,
                "capacity": pre.capacity,
            },
        )

    # Fetch rider coordinates from Redis BEFORE acquiring Postgres row locks.
    rider_state = None
    try:
        rider_state = await get_rider_live_state(redis, rider_id)
    except Exception:
        rider_state = None

    # Canonical lock ordering: Order -> Rider -> DispatchOffer (deadlock-free),
    # with immediate short-circuit bailouts after each lock.
    order = await db.scalar(
        select(Order).options(raiseload(Order.items)).where(Order.id == pre.order_id).with_for_update()
    )
    if order is None or order.status != "READY" or order.rider_id is not None:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="ORDER_ALREADY_ASSIGNED",
            message="Order is no longer available for assignment",
            details={
                "order_status": order.status if order else None,
                "assigned_rider_id": order.rider_id if order else None,
            },
        )

    rider = await db.scalar(select(Rider).where(Rider.id == rider_id).with_for_update())
    if rider is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="RIDER_NOT_FOUND",
            message=f"Rider '{rider_id}' was not found",
        )
    if rider.active_orders_count >= rider.capacity:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="RIDER_CAPACITY_EXCEEDED",
            message="Rider has already reached maximum carry capacity",
            details={
                "active_orders_count": rider.active_orders_count,
                "capacity": rider.capacity,
            },
        )

    offer = await db.scalar(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )
    if offer is None or offer.status != "PENDING" or offer.expires_at <= now:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="OFFER_UNAVAILABLE",
            message="Offer is no longer pending or has expired",
            details={"offer_status": offer.status if offer else None},
        )

    offer.status = "ACCEPTED"
    offer.updated_at = now

    discard_res = await db.execute(
        update(DispatchOffer)
        .where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.id != offer.id,
            DispatchOffer.status == "PENDING",
        )
        .values(status="DISCARDED", updated_at=now)
    )

    order.rider_id = rider.id
    order.assigned_at = now
    rider.active_orders_count += 1

    r_lat = float(rider_state["lat"]) if rider_state and "lat" in rider_state else rider.last_lat
    r_lng = float(rider_state["lng"]) if rider_state and "lng" in rider_state else rider.last_lng
    r_speed = float(rider_state["speed_kmh"]) if rider_state and rider_state.get("speed_kmh") else None

    order.eta_seconds = compute_eta_seconds(
        status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
        rider_lat=r_lat,
        rider_lng=r_lng,
        speed_kmh=r_speed,
    )

    db.add(
        OrderEvent(
            id=new_id(),
            order_id=order.id,
            event_type="RIDER_ASSIGNED",
            actor_role="rider",
            actor_id=rider.id,
            details={
                "offer_id": offer.id,
                "offered_amount": float(offer.offered_amount),
                "is_batched": offer.is_batched,
                "discarded_offers": int(discard_res.rowcount or 0),
                "rider_active_orders": rider.active_orders_count,
            },
        )
    )

    await db.commit()
    order_items = list(
        (await db.scalars(select(OrderItem).where(OrderItem.order_id == order.id))).all()
    )

    try:
        route_key = order_route_meta_key(order.id)
        active_key = rider_active_orders_key(rider.id)
        track_payload = build_tracking_payload(
            order_id=order.id,
            status=order.status,
            payment_status=order.payment_status,
            pickup_lat=order.pickup_lat,
            pickup_lng=order.pickup_lng,
            delivery_lat=order.delivery_lat,
            delivery_lng=order.delivery_lng,
            rider_id=rider.id,
            rider_state=rider_state,
            delivery_offering=float(order.delivery_offering),
            boost_applied=order.boost_applied,
        )
        pipe = redis.pipeline(transaction=False)
        pipe.hset(
            route_key,
            mapping={
                "status": order.status,
                "pickup_lat": str(order.pickup_lat),
                "pickup_lng": str(order.pickup_lng),
                "delivery_lat": str(order.delivery_lat),
                "delivery_lng": str(order.delivery_lng),
                "rider_id": rider.id,
            },
        )
        pipe.expire(route_key, 60 * 60 * 6)
        pipe.sadd(active_key, order.id)
        pipe.expire(active_key, 60 * 60 * 6)
        pipe.publish(tracking_channel(order.id), json.dumps(track_payload))
        await pipe.execute()
    except Exception as exc:
        structlog.get_logger(__name__).debug("accept_sse_publish_skipped", error=str(exc))

    return {
        "accepted": True,
        "offer_id": offer.id,
        "order_id": order.id,
        "rider_id": rider.id,
        "offered_amount": float(offer.offered_amount),
        "discarded_other_offers": int(discard_res.rowcount or 0),
        "order": serialize_order(order, items=order_items),
    }
