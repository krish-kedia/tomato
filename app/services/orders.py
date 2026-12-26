"""Order lifecycle business logic: idempotent creation, state machine, cancellations, refunds."""

import hashlib
import json
from decimal import Decimal
from typing import Any

import structlog
from fastapi import status
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.redis_client import get_redis
from app.core.security import Actor
from app.db.models import (
    DispatchOffer,
    IdempotencyKey,
    MenuItem,
    Order,
    OrderEvent,
    OrderItem,
    Restaurant,
    Rider,
    new_id,
    utcnow,
)
from app.services.geo import (
    cache_order_route_meta,
    compute_eta_seconds,
    count_zone_online_riders,
    haversine_km,
)
from app.services.queue_bus import enqueue_dispatch
from app.services.tracking import publish_order_snapshot

ALLOWED_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED", "CANCELLED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


def serialize_order(order: Order, items: list[OrderItem] | None = None) -> dict[str, Any]:
    """Serialize an Order ORM instance into the canonical JSON response."""
    order_items = items if items is not None else order.items
    return {
        "id": order.id,
        "status": order.status,
        "total": float(order.total),
        "subtotal": float(order.subtotal),
        "delivery_fee": float(order.delivery_fee),
        "payment_status": order.payment_status,
        "refund_status": order.refund_status,
        "refund_amount": float(order.refund_amount),
        "customer_id": order.customer_id,
        "restaurant_id": order.restaurant_id,
        "rider_id": order.rider_id,
        "delivery_offering": float(order.delivery_offering),
        "boost_applied": order.boost_applied,
        "surge_multiplier": float(order.surge_multiplier),
        "eta_seconds": order.eta_seconds,
        "pickup_location": {"lat": order.pickup_lat, "lng": order.pickup_lng},
        "delivery_location": {"lat": order.delivery_lat, "lng": order.delivery_lng},
        "items": [
            {
                "id": item.id,
                "menu_item_id": item.menu_item_id,
                "name": item.name,
                "quantity": item.quantity,
                "unit_price": float(item.unit_price),
                "line_total": float(item.line_total),
            }
            for item in order_items
        ],
        "cancellation_reason": order.cancellation_reason,
        "cancelled_by_role": order.cancelled_by_role,
        "created_at": order.created_at.isoformat() if order.created_at else None,
        "paid_at": order.paid_at.isoformat() if order.paid_at else None,
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "assigned_at": order.assigned_at.isoformat() if order.assigned_at else None,
        "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
    }


def _canonical_request_hash(payload_dict: dict[str, Any]) -> str:
    canonical = json.dumps(payload_dict, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def create_order_idempotent(
    *,
    db: AsyncSession,
    actor: Actor,
    idempotency_key: str,
    restaurant_id: str,
    raw_items: list[dict[str, Any]],
    delivery_lat: float | None,
    delivery_lng: float | None,
) -> tuple[dict[str, Any], int, bool]:
    """Create an order idempotently with server-side menu pricing.

    Returns (order_dict, http_status_code, is_replayed).
    """
    settings = get_settings()
    req_hash = _canonical_request_hash(
        {
            "restaurant_id": restaurant_id,
            "items": raw_items,
            "delivery_lat": delivery_lat,
            "delivery_lng": delivery_lng,
        }
    )

    stmt = (
        pg_insert(IdempotencyKey)
        .values(
            id=new_id(),
            actor_id=actor.id,
            key=idempotency_key,
            request_hash=req_hash,
        )
        .on_conflict_do_nothing(constraint="uq_idempotency_actor_key")
    )
    res = await db.execute(stmt)

    if res.rowcount == 0:
        existing = await db.scalar(
            select(IdempotencyKey)
            .where(IdempotencyKey.actor_id == actor.id, IdempotencyKey.key == idempotency_key)
            .with_for_update()
        )
        if existing is None:
            raise AppError(
                status_code=status.HTTP_409_CONFLICT,
                code="IDEMPOTENCY_STATE_ERROR",
                message="Concurrent idempotency conflict; retry request",
            )
        if existing.request_hash != req_hash:
            raise AppError(
                status_code=status.HTTP_409_CONFLICT,
                code="IDEMPOTENCY_KEY_CONFLICT",
                message="Idempotency-Key already used with a different request payload",
            )
        if existing.response_body is not None:
            return existing.response_body, existing.response_status or 201, True

    rest_menu_rows = (
        await db.execute(
            select(Restaurant, MenuItem)
            .outerjoin(
                MenuItem,
                (MenuItem.restaurant_id == Restaurant.id) & MenuItem.is_available.is_(True),
            )
            .where(Restaurant.id == restaurant_id)
        )
    ).all()
    if not rest_menu_rows:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="RESTAURANT_NOT_FOUND",
            message=f"Restaurant '{restaurant_id}' was not found",
        )
    restaurant = rest_menu_rows[0][0]
    eff_delivery_lat = delivery_lat if delivery_lat is not None else round(restaurant.lat + 0.008, 6)
    eff_delivery_lng = delivery_lng if delivery_lng is not None else round(restaurant.lng + 0.008, 6)

    menu_rows = [item for _, item in rest_menu_rows if item is not None]
    if not menu_rows:
        raise AppError(
            status_code=status.HTTP_400_BAD_REQUEST,
            code="EMPTY_RESTAURANT_MENU",
            message="Restaurant has no available menu items",
        )

    by_id = {m.id: m for m in menu_rows}
    by_name = {m.name.strip().lower(): m for m in menu_rows}

    order_id = new_id()
    subtotal = Decimal("0.00")
    order_items: list[OrderItem] = []

    for entry in raw_items:
        qty = int(entry["quantity"])
        menu_item: MenuItem | None = None
        mid = entry.get("menu_item_id")
        mname = entry.get("name")
        if mid:
            menu_item = by_id.get(str(mid))
        elif mname:
            menu_item = by_name.get(str(mname).strip().lower())
        if menu_item is None:
            raise AppError(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="MENU_ITEM_NOT_FOUND",
                message="Requested item does not exist on this restaurant's menu",
                details={"menu_item_id": mid, "name": mname},
            )
        line_total = (menu_item.unit_price * qty).quantize(Decimal("0.01"))
        subtotal += line_total
        order_items.append(
            OrderItem(
                id=new_id(),
                order_id=order_id,
                menu_item_id=menu_item.id,
                name=menu_item.name,
                quantity=qty,
                unit_price=menu_item.unit_price,
                line_total=line_total,
            )
        )

    dist_km = haversine_km(restaurant.lat, restaurant.lng, eff_delivery_lat, eff_delivery_lng)
    base_offering = Decimal(str(round(max(settings.base_delivery_offering, 25.0 + dist_km * 8.0), 2)))
    delivery_fee = base_offering
    total = (subtotal + delivery_fee).quantize(Decimal("0.01"))
    initial_eta = compute_eta_seconds(
        status="PLACED",
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        delivery_lat=eff_delivery_lat,
        delivery_lng=eff_delivery_lng,
    )

    order = Order(
        id=order_id,
        customer_id=actor.id,
        restaurant_id=restaurant.id,
        status="PLACED",
        payment_status="PENDING",
        refund_status="NONE",
        refund_amount=Decimal("0.00"),
        subtotal=subtotal,
        delivery_fee=delivery_fee,
        total=total,
        base_delivery_offering=base_offering,
        delivery_offering=base_offering,
        boost_applied=False,
        surge_multiplier=Decimal("1.00"),
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        delivery_lat=eff_delivery_lat,
        delivery_lng=eff_delivery_lng,
        eta_seconds=initial_eta,
        items=order_items,
    )
    db.add(order)
    await db.flush()
    db.add(
        OrderEvent(
            id=new_id(),
            order_id=order_id,
            event_type="ORDER_PLACED",
            actor_role=actor.role,
            actor_id=actor.id,
            details={"total": float(total), "items_count": len(order_items)},
        )
    )
    order_dict = serialize_order(order)

    await db.execute(
        update(IdempotencyKey)
        .where(IdempotencyKey.actor_id == actor.id, IdempotencyKey.key == idempotency_key)
        .values(
            response_status=status.HTTP_201_CREATED,
            response_body=order_dict,
            order_id=order_id,
        )
    )
    await db.commit()

    try:
        redis = get_redis()
        await cache_order_route_meta(
            redis,
            order_id=order_id,
            status="PLACED",
            pickup_lat=restaurant.lat,
            pickup_lng=restaurant.lng,
            delivery_lat=eff_delivery_lat,
            delivery_lng=eff_delivery_lng,
        )
    except Exception as exc:
        structlog.get_logger(__name__).debug("order_route_cache_skipped", error=str(exc))

    return order_dict, status.HTTP_201_CREATED, False


def assert_order_read_access(actor: Actor, order: Order) -> None:
    """Verify actor can read/track this order."""
    if actor.role == "admin":
        return
    if actor.role == "customer" and order.customer_id == actor.id:
        return
    if actor.role == "restaurant" and order.restaurant_id == (actor.entity_id or actor.id):
        return
    if actor.role == "rider" and order.rider_id == (actor.entity_id or actor.id):
        return
    raise AppError(
        status_code=status.HTTP_403_FORBIDDEN,
        code="ORDER_ACCESS_DENIED",
        message="You do not have permission to view this order",
    )


async def transition_order_status(
    *,
    db: AsyncSession,
    actor: Actor,
    order_id: str,
    target_status: str,
    reason: str | None = None,
) -> dict[str, Any]:
    """Execute a legal order state transition with role, payment, refund, and dispatch rules."""
    settings = get_settings()
    redis = get_redis()

    order = await db.scalar(select(Order).where(Order.id == order_id).with_for_update())
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' was not found",
        )

    if target_status not in ALLOWED_TRANSITIONS.get(order.status, set()):
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="INVALID_STATE_TRANSITION",
            message=f"Cannot transition order from {order.status} to {target_status}",
            details={"current_status": order.status, "target_status": target_status},
        )

    now = utcnow()
    actor_entity = actor.entity_id or actor.id
    should_enqueue_dispatch = False
    assigned_rider_id = order.rider_id

    if target_status == "ACCEPTED":
        if actor.role not in {"restaurant", "admin"} or (
            actor.role == "restaurant" and order.restaurant_id != actor_entity
        ):
            raise AppError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN_STATUS_TRANSITION",
                message="Only the owning restaurant or admin can accept this order",
            )
        if order.payment_status != "SUCCEEDED":
            raise AppError(
                status_code=status.HTTP_409_CONFLICT,
                code="PAYMENT_REQUIRED",
                message="Order cannot be accepted before payment succeeds",
                details={"payment_status": order.payment_status},
            )
        order.status = "ACCEPTED"
        order.accepted_at = now

    elif target_status == "READY":
        if actor.role not in {"restaurant", "admin"} or (
            actor.role == "restaurant" and order.restaurant_id != actor_entity
        ):
            raise AppError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN_STATUS_TRANSITION",
                message="Only the owning restaurant or admin can mark this order READY",
            )
        order.status = "READY"
        order.ready_at = now

        # Surge-aware initial rider offering calculation (never dispatching inside HTTP request).
        surge_mult = await _compute_zone_surge_multiplier(
            db=db, lat=order.pickup_lat, lng=order.pickup_lng
        )
        order.surge_multiplier = surge_mult
        order.delivery_offering = (order.base_delivery_offering * surge_mult).quantize(Decimal("0.01"))
        should_enqueue_dispatch = True

    elif target_status == "PICKED_UP":
        if actor.role not in {"rider", "admin"} or (
            actor.role == "rider" and order.rider_id != actor_entity
        ):
            raise AppError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN_STATUS_TRANSITION",
                message="Only the assigned rider or admin can mark this order PICKED_UP",
            )
        if not order.rider_id:
            raise AppError(
                status_code=status.HTTP_409_CONFLICT,
                code="RIDER_NOT_ASSIGNED",
                message="Cannot mark PICKED_UP before a rider is assigned",
            )
        order.status = "PICKED_UP"
        order.picked_up_at = now

    elif target_status == "DELIVERED":
        if actor.role not in {"rider", "admin"} or (
            actor.role == "rider" and order.rider_id != actor_entity
        ):
            raise AppError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN_STATUS_TRANSITION",
                message="Only the assigned rider or admin can mark this order DELIVERED",
            )
        order.status = "DELIVERED"
        order.delivered_at = now
        order.eta_seconds = 0
        if order.rider_id:
            rider = await db.scalar(select(Rider).where(Rider.id == order.rider_id).with_for_update())
            if rider is not None and rider.active_orders_count > 0:
                rider.active_orders_count -= 1

    elif target_status == "CANCELLED":
        if actor.role == "customer":
            if order.customer_id != actor.id:
                raise AppError(
                    status_code=status.HTTP_403_FORBIDDEN,
                    code="FORBIDDEN_STATUS_TRANSITION",
                    message="You can only cancel your own order",
                )
            if order.status == "PICKED_UP":
                raise AppError(
                    status_code=status.HTTP_409_CONFLICT,
                    code="CANCELLATION_WINDOW_CLOSED",
                    message="Customer cannot cancel an order after PICKED_UP",
                )
            if order.payment_status == "SUCCEEDED":
                elapsed = (now - order.created_at).total_seconds()
                if elapsed <= settings.customer_full_refund_seconds:
                    order.refund_status = "FULL_REFUND"
                    order.refund_amount = order.total
                else:
                    order.refund_status = "NO_REFUND"
                    order.refund_amount = Decimal("0.00")
            else:
                order.refund_status = "NONE"
                order.refund_amount = Decimal("0.00")
        elif actor.role == "restaurant":
            if order.restaurant_id != actor_entity:
                raise AppError(
                    status_code=status.HTTP_403_FORBIDDEN,
                    code="FORBIDDEN_STATUS_TRANSITION",
                    message="You can only cancel orders for your own restaurant",
                )
            if order.status == "PICKED_UP":
                raise AppError(
                    status_code=status.HTTP_409_CONFLICT,
                    code="CANCELLATION_WINDOW_CLOSED",
                    message="Restaurant cannot cancel an order after PICKED_UP",
                )
            if order.payment_status == "SUCCEEDED":
                order.refund_status = "FULL_REFUND"
                order.refund_amount = order.total
        elif actor.role == "admin":
            if order.payment_status == "SUCCEEDED":
                order.refund_status = "FULL_REFUND"
                order.refund_amount = order.total
        else:
            raise AppError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN_STATUS_TRANSITION",
                message="Riders cannot cancel orders directly",
            )

        order.status = "CANCELLED"
        order.cancelled_at = now
        order.cancellation_reason = reason
        order.cancelled_by_role = actor.role
        order.eta_seconds = 0

        await db.execute(
            update(DispatchOffer)
            .where(DispatchOffer.order_id == order.id, DispatchOffer.status == "PENDING")
            .values(status="DISCARDED", updated_at=now)
        )
        if order.rider_id:
            rider = await db.scalar(select(Rider).where(Rider.id == order.rider_id).with_for_update())
            if rider is not None and rider.active_orders_count > 0:
                rider.active_orders_count -= 1

    db.add(
        OrderEvent(
            id=new_id(),
            order_id=order.id,
            event_type=f"ORDER_{order.status}",
            actor_role=actor.role,
            actor_id=actor.id,
            details={
                "reason": reason,
                "refund_status": order.refund_status,
                "refund_amount": float(order.refund_amount),
                "surge_multiplier": float(order.surge_multiplier),
            },
        )
    )
    await db.commit()

    try:
        await cache_order_route_meta(
            redis,
            order_id=order.id,
            status=order.status,
            pickup_lat=order.pickup_lat,
            pickup_lng=order.pickup_lng,
            delivery_lat=order.delivery_lat,
            delivery_lng=order.delivery_lng,
            rider_id=assigned_rider_id,
        )
        await publish_order_snapshot(redis, order)
    except Exception as exc:
        structlog.get_logger(__name__).debug("status_sse_publish_skipped", error=str(exc))

    if should_enqueue_dispatch:
        await enqueue_dispatch(
            order_id=order.id,
            reason="order_ready",
            delay_seconds=0,
            attempt=1,
            idempotency_key=f"ready:{order.id}",
        )

    return serialize_order(order)


async def _compute_zone_surge_multiplier(
    *, db: AsyncSession, lat: float, lng: float
) -> Decimal:
    """Estimate demand/supply ratio near restaurant and compute surge multiplier."""
    try:
        redis = get_redis()
        online_riders = await count_zone_online_riders(redis, lat=lat, lng=lng, radius_km=3.0)
    except Exception:
        online_riders = 0

    rows = (
        await db.execute(
            select(Order.pickup_lat, Order.pickup_lng).where(
                Order.status.in_(["ACCEPTED", "READY"])
            )
        )
    ).all()
    local_demand = sum(
        1 for p_lat, p_lng in rows if haversine_km(lat, lng, p_lat, p_lng) <= 3.0
    )

    if online_riders == 0 and local_demand >= 2:
        return Decimal("1.50")
    ratio = local_demand / max(1, online_riders)
    if ratio >= 2.0:
        return Decimal("1.50")
    if ratio >= 1.2:
        return Decimal("1.25")
    return Decimal("1.00")
