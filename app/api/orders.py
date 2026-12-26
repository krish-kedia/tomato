"""Order API endpoints: creation, status transitions, retrieval, and SSE tracking."""

from typing import Any, Literal

from fastapi import APIRouter, Depends, Header, Response, status
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import AliasChoices, BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.security import Actor, get_current_actor, require_roles
from app.db.models import Order
from app.db.session import get_db, get_session_factory
from app.services.orders import (
    assert_order_read_access,
    create_order_idempotent,
    serialize_order,
    transition_order_status,
)
from app.services.tracking import stream_order_tracking

router = APIRouter(prefix="/api/orders", tags=["Orders"])


class DeliveryLocationInput(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


class OrderItemInput(BaseModel):
    menu_item_id: str | None = Field(
        default=None,
        validation_alias=AliasChoices("menu_item_id", "item_id", "id"),
    )
    name: str | None = Field(default=None, min_length=1, max_length=160)
    quantity: int = Field(
        default=1,
        ge=1,
        le=50,
        validation_alias=AliasChoices("quantity", "qty"),
    )


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(..., min_length=1)
    items: list[OrderItemInput] = Field(..., min_length=1, max_length=50)
    delivery_location: DeliveryLocationInput | None = Field(
        default=None,
        validation_alias=AliasChoices("delivery_location", "dropoff", "location"),
    )


class OrderStatusRequest(BaseModel):
    status: Literal["ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
    reason: str | None = Field(default=None, max_length=500)


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_order(
    payload: CreateOrderRequest,
    response: Response,
    idempotency_key: str = Header(..., min_length=1, max_length=255, alias="Idempotency-Key"),
    actor: Actor = Depends(require_roles("customer", "admin")),
    db: AsyncSession = Depends(get_db),
) -> JSONResponse:
    """Create a new order idempotently with server-computed decimal totals."""
    for item in payload.items:
        if not item.menu_item_id and not item.name:
            raise AppError(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                code="INVALID_ORDER_ITEM",
                message="Each order item must specify menu_item_id or name",
            )

    raw_items = [
        {
            "menu_item_id": item.menu_item_id,
            "name": item.name,
            "quantity": item.quantity,
        }
        for item in payload.items
    ]
    order_dict, code, replayed = await create_order_idempotent(
        db=db,
        actor=actor,
        idempotency_key=idempotency_key,
        restaurant_id=payload.restaurant_id,
        raw_items=raw_items,
        delivery_lat=payload.delivery_location.lat if payload.delivery_location else None,
        delivery_lng=payload.delivery_location.lng if payload.delivery_location else None,
    )
    headers = {"Idempotent-Replayed": "true"} if replayed else {}
    return JSONResponse(status_code=code, content=order_dict, headers=headers)


@router.get("/{order_id}")
async def get_order(
    order_id: str,
    actor: Actor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """Fetch an order by ID with role-based access enforcement."""
    order = await db.get(Order, order_id)
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' was not found",
        )
    assert_order_read_access(actor, order)
    return serialize_order(order)


@router.post("/{order_id}/status")
async def update_order_status(
    order_id: str,
    payload: OrderStatusRequest,
    actor: Actor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """Advance or cancel an order according to legal state transitions and payment/refund rules."""
    return await transition_order_status(
        db=db,
        actor=actor,
        order_id=order_id,
        target_status=payload.status,
        reason=payload.reason,
    )


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: str,
    actor: Actor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> StreamingResponse:
    """Server-Sent Events stream emitting live rider location, status, and dynamic ETA."""
    order = await db.get(Order, order_id)
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' was not found",
        )
    assert_order_read_access(actor, order)

    return StreamingResponse(
        stream_order_tracking(order_id=order_id, session_factory=get_session_factory()),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
