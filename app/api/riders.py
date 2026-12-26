"""Rider endpoints: 5s location ingestion, pending offers listing, and atomic offer acceptance."""

import json
from typing import Any

from fastapi import APIRouter, Depends, status
from pydantic import BaseModel, Field
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.redis_client import get_redis
from app.core.security import Actor, require_roles
from app.db.models import DispatchOffer, Order, Rider, utcnow
from app.db.session import get_db
from app.services.dispatch import accept_offer_atomic
from app.services.geo import ingest_rider_ping, order_route_meta_key
from app.services.tracking import build_tracking_payload, tracking_channel

router = APIRouter(prefix="/api/riders", tags=["Riders"])


class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    speed_kmh: float | None = Field(default=None, gt=0.0, le=120.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)


def _assert_rider_access(actor: Actor, rider_id: str) -> None:
    if actor.role == "admin":
        return
    if actor.role == "rider" and (actor.entity_id or actor.id) == rider_id:
        return
    raise AppError(
        status_code=status.HTTP_403_FORBIDDEN,
        code="RIDER_ACCESS_DENIED",
        message="You do not have permission to act for this rider",
    )


@router.post("/{rider_id}/location")
async def ingest_rider_location(
    rider_id: str,
    payload: RiderLocationRequest,
    actor: Actor = Depends(require_roles("rider", "admin")),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """Ingest rider GPS ping into Redis GEO + 60s TTL and publish live ETA updates."""
    _assert_rider_access(actor, rider_id)
    redis = get_redis()

    active_order_ids, should_sync_db = await ingest_rider_ping(
        redis,
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        speed_kmh=payload.speed_kmh,
        heading=payload.heading,
        db_sync_interval_seconds=15,
    )

    if should_sync_db:
        res = await db.execute(
            update(Rider)
            .where(Rider.id == rider_id)
            .values(
                last_lat=payload.lat,
                last_lng=payload.lng,
                last_seen_at=utcnow(),
                is_online=True,
            )
        )
        if res.rowcount == 0:
            raise AppError(
                status_code=status.HTTP_404_NOT_FOUND,
                code="RIDER_NOT_FOUND",
                message=f"Rider '{rider_id}' was not found",
            )
        await db.commit()

    # Push live location + recalculated ETA over Redis Pub/Sub to SSE subscribers in pipelined RTTs.
    if active_order_ids:
        rider_state = {"lat": payload.lat, "lng": payload.lng, "speed_kmh": payload.speed_kmh}
        meta_pipe = redis.pipeline(transaction=False)
        for oid in active_order_ids:
            meta_pipe.hgetall(order_route_meta_key(oid))
        metas = await meta_pipe.execute()

        pub_pipe = redis.pipeline(transaction=False)
        published = 0
        for oid, meta in zip(active_order_ids, metas, strict=True):
            if not meta or meta.get("status") in {"DELIVERED", "CANCELLED"}:
                continue
            track_payload = build_tracking_payload(
                order_id=oid,
                status=meta["status"],
                payment_status="SUCCEEDED",
                pickup_lat=float(meta["pickup_lat"]),
                pickup_lng=float(meta["pickup_lng"]),
                delivery_lat=float(meta["delivery_lat"]),
                delivery_lng=float(meta["delivery_lng"]),
                rider_id=rider_id,
                rider_state=rider_state,
            )
            pub_pipe.publish(tracking_channel(oid), json.dumps(track_payload))
            published += 1
        if published:
            await pub_pipe.execute()

    return {
        "ok": True,
        "rider_id": rider_id,
        "lat": payload.lat,
        "lng": payload.lng,
        "active_orders": active_order_ids,
    }


@router.get("/{rider_id}/offers")
async def get_rider_offers(
    rider_id: str,
    actor: Actor = Depends(require_roles("rider", "admin")),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """Return active broadcasted dispatch offers for this rider (test hook contract)."""
    _assert_rider_access(actor, rider_id)
    now = utcnow()
    rows = (
        await db.execute(
            select(DispatchOffer, Order)
            .join(Order, Order.id == DispatchOffer.order_id)
            .join(Rider, Rider.id == DispatchOffer.rider_id)
            .where(
                DispatchOffer.rider_id == rider_id,
                DispatchOffer.status == "PENDING",
                DispatchOffer.expires_at > now,
                Rider.active_orders_count < Rider.capacity,
                Order.status == "READY",
                Order.rider_id.is_(None),
            )
            .order_by(DispatchOffer.distance_km.asc(), DispatchOffer.created_at.asc())
            .limit(12)
        )
    ).all()

    return {
        "offers": [
            {
                "offer_id": offer.id,
                "order_id": offer.order_id,
                "offered_amount": float(offer.offered_amount),
                "is_batched": offer.is_batched,
                "distance_km": offer.distance_km,
                "expires_at": offer.expires_at.isoformat(),
            }
            for offer, _ in rows
        ]
    }


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_rider_offer(
    rider_id: str,
    offer_id: str,
    actor: Actor = Depends(require_roles("rider", "admin")),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """Atomically accept a pending offer and discard all competing offers for the order."""
    _assert_rider_access(actor, rider_id)
    redis = get_redis()
    return await accept_offer_atomic(
        db=db,
        redis=redis,
        rider_id=rider_id,
        offer_id=offer_id,
    )
