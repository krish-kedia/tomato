"""AI support & ops delay classification endpoints (M7)."""

from typing import Any

from fastapi import APIRouter, Depends, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.redis_client import get_redis
from app.core.security import Actor, get_current_actor, require_roles
from app.db.models import Order, OrderDelayLog
from app.db.session import get_db
from app.services.ai_support import UUID_RE, answer_support_question
from app.services.orders import assert_order_read_access

router = APIRouter(tags=["AI Support & Ops"])


class SupportAskRequest(BaseModel):
    question: str = Field(..., min_length=2, max_length=1000)
    order_id: str | None = Field(default=None)


@router.post("/api/support/ask")
async def support_ask(
    payload: SupportAskRequest,
    actor: Actor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """Answer order status and delay questions strictly via live DB/Redis tool calls."""
    order_id = payload.order_id
    if not order_id:
        match = UUID_RE.search(payload.question)
        if match:
            order_id = match.group(0)
    if not order_id:
        raise AppError(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            code="MISSING_ORDER_ID",
            message="Provide order_id in request body or include order UUID in question",
        )

    order = await db.get(Order, order_id)
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' was not found",
        )
    assert_order_read_access(actor, order)

    redis = get_redis()
    return await answer_support_question(
        db=db,
        redis=redis,
        order_id=order_id,
        question=payload.question,
    )


@router.get("/api/ops/delays")
async def list_ops_delays(
    limit: int = 50,
    actor: Actor = Depends(require_roles("admin", "restaurant")),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """List recent ops delay classifications logged from support & diagnostics."""
    safe_limit = max(1, min(200, limit))
    stmt = select(OrderDelayLog).order_by(OrderDelayLog.created_at.desc()).limit(safe_limit)
    if actor.role == "restaurant":
        rest_id = actor.entity_id or actor.id
        stmt = (
            select(OrderDelayLog)
            .join(Order, Order.id == OrderDelayLog.order_id)
            .where(Order.restaurant_id == rest_id)
            .order_by(OrderDelayLog.created_at.desc())
            .limit(safe_limit)
        )
    rows = (await db.scalars(stmt)).all()
    return {
        "delays": [
            {
                "id": row.id,
                "order_id": row.order_id,
                "classification": row.classification,
                "reason": row.reason,
                "details": row.details,
                "created_at": row.created_at.isoformat(),
            }
            for row in rows
        ]
    }
