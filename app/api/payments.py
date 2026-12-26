"""Signed payment webhook endpoint (M6)."""

import hashlib
import json
from decimal import Decimal, InvalidOperation
from typing import Any

import structlog
from fastapi import APIRouter, Depends, Header, Request, status
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import raiseload

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.redis_client import get_redis
from app.core.security import verify_webhook_signature
from app.db.models import Order, OrderEvent, PaymentEvent, new_id, utcnow
from app.db.session import get_db
from app.services.tracking import publish_order_snapshot

router = APIRouter(prefix="/api/payments", tags=["Payments"])


class PaymentWebhookData(BaseModel):
    order_id: str
    amount: float | int | str


class PaymentWebhookPayload(BaseModel):
    id: str
    type: str
    data: PaymentWebhookData


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """Verify HMAC signature, process payment event idempotently, and unlock order acceptance."""
    settings = get_settings()
    raw_body = await request.body()
    verify_webhook_signature(raw_body, x_signature, settings.webhook_secret)

    try:
        parsed_json = json.loads(raw_body.decode("utf-8"))
        payload = PaymentWebhookPayload.model_validate(parsed_json)
    except Exception as exc:
        raise AppError(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            code="INVALID_WEBHOOK_PAYLOAD",
            message="Webhook body does not match expected schema",
        ) from exc

    try:
        amount_dec = Decimal(str(payload.data.amount)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError) as exc:
        raise AppError(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            code="INVALID_PAYMENT_AMOUNT",
            message="Invalid decimal amount in webhook payload",
        ) from exc

    payload_hash = hashlib.sha256(raw_body).hexdigest()

    insert_stmt = (
        pg_insert(PaymentEvent)
        .values(
            event_id=payload.id,
            event_type=payload.type,
            order_id=payload.data.order_id,
            amount=amount_dec,
            payload_hash=payload_hash,
        )
        .on_conflict_do_nothing(index_elements=[PaymentEvent.event_id])
    )
    res = await db.execute(insert_stmt)
    if res.rowcount == 0:
        await db.rollback()
        return {"received": True, "idempotent_replay": True, "event_id": payload.id}

    order = await db.scalar(
        select(Order)
        .options(raiseload(Order.items))
        .where(Order.id == payload.data.order_id)
        .with_for_update()
    )
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{payload.data.order_id}' was not found",
        )

    if payload.type == "payment.succeeded":
        expected_total = order.total.quantize(Decimal("0.01"))
        if amount_dec != expected_total:
            raise AppError(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="PAYMENT_AMOUNT_MISMATCH",
                message="Payment amount does not match order total",
                details={"expected": float(expected_total), "received": float(amount_dec)},
            )

        if order.payment_status != "SUCCEEDED":
            order.payment_status = "SUCCEEDED"
            order.paid_at = utcnow()
            db.add(
                OrderEvent(
                    id=new_id(),
                    order_id=order.id,
                    event_type="PAYMENT_SUCCEEDED",
                    actor_role="payment_webhook",
                    actor_id=payload.id,
                    details={"amount": float(amount_dec), "event_id": payload.id},
                )
            )
    elif payload.type == "payment.failed" and order.payment_status != "SUCCEEDED":
        order.payment_status = "FAILED"
        db.add(
            OrderEvent(
                id=new_id(),
                order_id=order.id,
                event_type="PAYMENT_FAILED",
                actor_role="payment_webhook",
                actor_id=payload.id,
                details={"amount": float(amount_dec), "event_id": payload.id},
            )
        )

    await db.commit()

    try:
        redis = get_redis()
        await publish_order_snapshot(redis, order)
    except Exception as exc:
        structlog.get_logger(__name__).debug("payment_sse_publish_skipped", error=str(exc))

    return {
        "received": True,
        "idempotent_replay": False,
        "event_id": payload.id,
        "order_id": order.id,
        "status": order.status,
        "payment_status": order.payment_status,
    }
