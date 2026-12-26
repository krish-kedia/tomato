"""AI support agent (M7) using real DB/Redis tool calls via Gemini + deterministic fallback."""

import re
from typing import Any

import redis.asyncio as aioredis
from google import genai
from google.genai import types
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.db.models import (
    DispatchOffer,
    Order,
    OrderDelayLog,
    OrderEvent,
    Restaurant,
    new_id,
    utcnow,
)
from app.services.geo import compute_eta_seconds, get_rider_live_state

UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)


class SupportTools:
    """Real data lookup tools backed strictly by Postgres and Redis (never fabricated)."""

    def __init__(self, db: AsyncSession, redis: aioredis.Redis, order_id: str) -> None:
        self.db = db
        self.redis = redis
        self.order_id = order_id
        self.calls: list[dict[str, Any]] = []

    def _record(self, name: str, args: dict[str, Any], result: dict[str, Any]) -> dict[str, Any]:
        self.calls.append({"tool": name, "args": args, "result": result})
        return result

    async def get_order_snapshot(self, order_id: str | None = None) -> dict[str, Any]:
        oid = order_id or self.order_id
        order = await self.db.get(Order, oid)
        if order is None:
            return self._record("get_order_snapshot", {"order_id": oid}, {"found": False})
        result = {
            "found": True,
            "order_id": order.id,
            "status": order.status,
            "payment_status": order.payment_status,
            "refund_status": order.refund_status,
            "total": float(order.total),
            "rider_id": order.rider_id,
            "delivery_offering": float(order.delivery_offering),
            "boost_applied": order.boost_applied,
            "surge_multiplier": float(order.surge_multiplier),
            "created_at": order.created_at.isoformat() if order.created_at else None,
            "paid_at": order.paid_at.isoformat() if order.paid_at else None,
            "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
            "ready_at": order.ready_at.isoformat() if order.ready_at else None,
            "assigned_at": order.assigned_at.isoformat() if order.assigned_at else None,
            "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
            "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
            "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
        }
        return self._record("get_order_snapshot", {"order_id": oid}, result)

    async def get_order_timeline(self, order_id: str | None = None) -> dict[str, Any]:
        oid = order_id or self.order_id
        events = (
            await self.db.scalars(
                select(OrderEvent)
                .where(OrderEvent.order_id == oid)
                .order_by(OrderEvent.created_at.asc())
                .limit(30)
            )
        ).all()
        result = {
            "order_id": oid,
            "events": [
                {
                    "event_type": ev.event_type,
                    "actor_role": ev.actor_role,
                    "details": ev.details,
                    "created_at": ev.created_at.isoformat(),
                }
                for ev in events
            ],
        }
        return self._record("get_order_timeline", {"order_id": oid}, result)

    async def get_dispatch_state(self, order_id: str | None = None) -> dict[str, Any]:
        oid = order_id or self.order_id
        rows = (
            await self.db.execute(
                select(DispatchOffer.status, func.count(DispatchOffer.id))
                .where(DispatchOffer.order_id == oid)
                .group_by(DispatchOffer.status)
            )
        ).all()
        counts = {str(st): int(cnt) for st, cnt in rows}
        result = {
            "order_id": oid,
            "pending_offers": counts.get("PENDING", 0),
            "accepted_offers": counts.get("ACCEPTED", 0),
            "discarded_offers": counts.get("DISCARDED", 0),
            "expired_offers": counts.get("EXPIRED", 0),
        }
        return self._record("get_dispatch_state", {"order_id": oid}, result)

    async def get_rider_live_location(self, order_id: str | None = None) -> dict[str, Any]:
        oid = order_id or self.order_id
        order = await self.db.get(Order, oid)
        if order is None or not order.rider_id:
            return self._record(
                "get_rider_live_location",
                {"order_id": oid},
                {"assigned": False, "rider_location": None, "eta_seconds": order.eta_seconds if order else None},
            )

        rider_state = None
        try:
            rider_state = await get_rider_live_state(self.redis, order.rider_id)
        except Exception:
            rider_state = None

        r_lat = float(rider_state["lat"]) if rider_state and "lat" in rider_state else None
        r_lng = float(rider_state["lng"]) if rider_state and "lng" in rider_state else None
        r_speed = (
            float(rider_state["speed_kmh"])
            if rider_state and rider_state.get("speed_kmh") is not None
            else None
        )
        eta_sec = compute_eta_seconds(
            status=order.status,
            pickup_lat=order.pickup_lat,
            pickup_lng=order.pickup_lng,
            delivery_lat=order.delivery_lat,
            delivery_lng=order.delivery_lng,
            rider_lat=r_lat,
            rider_lng=r_lng,
            speed_kmh=r_speed,
        )
        result = {
            "assigned": True,
            "rider_id": order.rider_id,
            "rider_online": rider_state is not None,
            "rider_location": {"lat": r_lat, "lng": r_lng} if r_lat is not None else None,
            "eta_seconds": eta_sec,
            "eta_minutes": round(eta_sec / 60.0, 1) if eta_sec is not None else None,
        }
        return self._record("get_rider_live_location", {"order_id": oid}, result)

    async def classify_order_delay(self, order_id: str | None = None) -> dict[str, Any]:
        oid = order_id or self.order_id
        order = await self.db.get(Order, oid)
        if order is None:
            return self._record(
                "classify_order_delay",
                {"order_id": oid},
                {"classification": "NOT_FOUND", "reason": "Order not found"},
            )

        now = utcnow()
        classification = "ON_TRACK"
        reason = "Order is progressing within expected SLA thresholds."
        details: dict[str, Any] = {"status": order.status, "payment_status": order.payment_status}

        if order.status == "DELIVERED":
            classification = "COMPLETED"
            reason = "Order has already been delivered."
        elif order.status == "CANCELLED":
            classification = "CANCELLED"
            reason = f"Order was cancelled ({order.cancellation_reason or 'no reason specified'})."
        elif order.status == "PLACED" and order.payment_status != "SUCCEEDED":
            elapsed = int((now - order.created_at).total_seconds())
            classification = "PAYMENT_PENDING"
            reason = f"Order is waiting for payment confirmation ({elapsed}s elapsed)."
            details["elapsed_seconds"] = elapsed
        elif order.status == "PLACED" and order.payment_status == "SUCCEEDED":
            anchor = order.paid_at or order.created_at
            elapsed = int((now - anchor).total_seconds())
            details["since_paid_seconds"] = elapsed
            if elapsed > 180:
                classification = "RESTAURANT_ACCEPT_DELAY"
                reason = f"Payment succeeded {elapsed}s ago, awaiting restaurant acceptance."
            else:
                reason = "Payment succeeded; awaiting restaurant confirmation."
        elif order.status == "ACCEPTED":
            restaurant = await self.db.get(Restaurant, order.restaurant_id)
            prep_limit_sec = (restaurant.prep_time_minutes if restaurant else 12) * 60
            anchor = order.accepted_at or order.created_at
            elapsed = int((now - anchor).total_seconds())
            details["prep_elapsed_seconds"] = elapsed
            details["prep_sla_seconds"] = prep_limit_sec
            if elapsed > prep_limit_sec:
                classification = "KITCHEN_PREP_DELAY"
                reason = f"Kitchen preparation has taken {elapsed}s (SLA {prep_limit_sec}s)."
            else:
                reason = f"Restaurant is preparing the food ({elapsed}s elapsed)."
        elif order.status == "READY" and order.rider_id is None:
            anchor = order.ready_at or order.created_at
            elapsed = int((now - anchor).total_seconds())
            pending_cnt = int(
                await self.db.scalar(
                    select(func.count(DispatchOffer.id)).where(
                        DispatchOffer.order_id == order.id,
                        DispatchOffer.status == "PENDING",
                    )
                )
                or 0
            )
            details.update(
                {
                    "ready_wait_seconds": elapsed,
                    "pending_offers": pending_cnt,
                    "boost_applied": order.boost_applied,
                }
            )
            if elapsed > 120:
                classification = "DISPATCH_NO_RIDER"
                boost_note = " Rider offering boosted by 20%." if order.boost_applied else ""
                reason = (
                    f"Order is READY and waiting for a rider for {elapsed}s "
                    f"({pending_cnt} active offers).{boost_note}"
                )
            else:
                reason = f"Order is READY and broadcasted to {pending_cnt} nearby riders."
        elif order.status == "READY" and order.rider_id is not None:
            anchor = order.assigned_at or order.ready_at or order.created_at
            elapsed = int((now - anchor).total_seconds())
            details["pickup_wait_seconds"] = elapsed
            if elapsed > 420:
                classification = "PICKUP_DELAY"
                reason = f"Rider {order.rider_id} assigned {elapsed}s ago and has not picked up yet."
            else:
                reason = f"Rider {order.rider_id} is on the way to the restaurant for pickup."
        elif order.status == "PICKED_UP":
            anchor = order.picked_up_at or order.created_at
            elapsed = int((now - anchor).total_seconds())
            details["transit_seconds"] = elapsed
            if elapsed > 1800:
                classification = "TRANSIT_DELAY"
                reason = f"Order has been in transit for {elapsed}s."
            else:
                reason = f"Rider {order.rider_id} has picked up the order and is in transit."

        return self._record(
            "classify_order_delay",
            {"order_id": oid},
            {"classification": classification, "reason": reason, "details": details},
        )


TOOL_DECLARATIONS = [
    types.FunctionDeclaration(
        name="get_order_snapshot",
        description="Get the real-time database status, payment state, rider assignment, and timestamps for an order.",
        parameters=types.Schema(
            type=types.Type.OBJECT,
            properties={"order_id": types.Schema(type=types.Type.STRING)},
            required=["order_id"],
        ),
    ),
    types.FunctionDeclaration(
        name="get_order_timeline",
        description="Fetch chronological status and dispatch events recorded for an order.",
        parameters=types.Schema(
            type=types.Type.OBJECT,
            properties={"order_id": types.Schema(type=types.Type.STRING)},
            required=["order_id"],
        ),
    ),
    types.FunctionDeclaration(
        name="get_dispatch_state",
        description="Fetch dispatch offer counts (pending, accepted, discarded, expired) for an order.",
        parameters=types.Schema(
            type=types.Type.OBJECT,
            properties={"order_id": types.Schema(type=types.Type.STRING)},
            required=["order_id"],
        ),
    ),
    types.FunctionDeclaration(
        name="get_rider_live_location",
        description="Fetch live rider GPS coordinates, online status, and dynamic ETA for an order.",
        parameters=types.Schema(
            type=types.Type.OBJECT,
            properties={"order_id": types.Schema(type=types.Type.STRING)},
            required=["order_id"],
        ),
    ),
    types.FunctionDeclaration(
        name="classify_order_delay",
        description="Classify the operational delay reason (e.g., PAYMENT_PENDING, KITCHEN_PREP_DELAY, DISPATCH_NO_RIDER, PICKUP_DELAY, TRANSIT_DELAY, ON_TRACK).",
        parameters=types.Schema(
            type=types.Type.OBJECT,
            properties={"order_id": types.Schema(type=types.Type.STRING)},
            required=["order_id"],
        ),
    ),
]


async def answer_support_question(
    *,
    db: AsyncSession,
    redis: aioredis.Redis,
    order_id: str,
    question: str,
) -> dict[str, Any]:
    """Answer customer/ops support queries using Gemini tool calls (with grounded fallback)."""
    settings = get_settings()
    tools = SupportTools(db=db, redis=redis, order_id=order_id)

    dispatch_map = {
        "get_order_snapshot": tools.get_order_snapshot,
        "get_order_timeline": tools.get_order_timeline,
        "get_dispatch_state": tools.get_dispatch_state,
        "get_rider_live_location": tools.get_rider_live_location,
        "classify_order_delay": tools.classify_order_delay,
    }

    answer_text: str | None = None
    used_llm = False

    if settings.gemini_api_key:
        try:
            client = genai.Client(api_key=settings.gemini_api_key)
            system_instruction = (
                "You are Tomato's order support assistant. You MUST call the provided tools "
                "to inspect live order, rider, dispatch, and delay data before answering. "
                "NEVER invent, guess, or assume an order status, rider location, or ETA. "
                "State exact facts returned by the tools clearly and concisely."
            )
            contents: list[types.Content] = [
                types.Content(
                    role="user",
                    parts=[types.Part.from_text(text=f"Order ID: {order_id}\nQuestion: {question}")],
                )
            ]
            config = types.GenerateContentConfig(
                system_instruction=system_instruction,
                tools=[types.Tool(function_declarations=TOOL_DECLARATIONS)],
                temperature=0.1,
            )

            for _ in range(5):
                resp = await client.aio.models.generate_content(
                    model=settings.gemini_model,
                    contents=contents,
                    config=config,
                )
                if resp.function_calls:
                    if resp.candidates and resp.candidates[0].content:
                        contents.append(resp.candidates[0].content)
                    response_parts: list[types.Part] = []
                    for fc in resp.function_calls:
                        fn = dispatch_map.get(fc.name)
                        args = dict(fc.args) if fc.args else {"order_id": order_id}
                        out = await fn(**args) if fn else {"error": f"Unknown tool {fc.name}"}
                        response_parts.append(
                            types.Part.from_function_response(
                                name=fc.name,
                                response={"result": out},
                            )
                        )
                    contents.append(types.Content(role="user", parts=response_parts))
                    continue

                if resp.text:
                    answer_text = resp.text.strip()
                    used_llm = True
                break
        except Exception:
            answer_text = None
            used_llm = False

    # Always ensure snapshot, live rider, and ops delay classification were executed from real data.
    snapshot = next(
        (c["result"] for c in tools.calls if c["tool"] == "get_order_snapshot"),
        None,
    ) or await tools.get_order_snapshot(order_id)

    rider_loc = next(
        (c["result"] for c in tools.calls if c["tool"] == "get_rider_live_location"),
        None,
    ) or await tools.get_rider_live_location(order_id)

    delay_info = next(
        (c["result"] for c in tools.calls if c["tool"] == "classify_order_delay"),
        None,
    ) or await tools.classify_order_delay(order_id)

    if not answer_text:
        if not snapshot.get("found"):
            answer_text = f"Order {order_id} was not found."
        else:
            status_str = snapshot["status"]
            eta_min = rider_loc.get("eta_minutes")
            eta_phrase = f" Estimated ETA: {eta_min} minutes." if eta_min is not None and status_str not in {"DELIVERED", "CANCELLED"} else ""
            loc = rider_loc.get("rider_location")
            loc_phrase = (
                f" Rider {rider_loc['rider_id']} is at ({loc['lat']:.4f}, {loc['lng']:.4f})."
                if loc
                else ""
            )
            answer_text = (
                f"Order {order_id} is currently {status_str} "
                f"(payment: {snapshot['payment_status']}). "
                f"{delay_info['reason']}{loc_phrase}{eta_phrase}"
            ).strip()

    # Persist ops delay classification log.
    if snapshot.get("found"):
        db.add(
            OrderDelayLog(
                id=new_id(),
                order_id=order_id,
                classification=delay_info["classification"],
                reason=delay_info["reason"],
                question=question,
                details=delay_info.get("details", {}),
            )
        )
        await db.commit()

    return {
        "order_id": order_id,
        "status": snapshot.get("status"),
        "answer": answer_text,
        "delay_classification": delay_info["classification"],
        "delay_reason": delay_info["reason"],
        "eta_seconds": rider_loc.get("eta_seconds"),
        "rider_location": rider_loc.get("rider_location"),
        "tool_calls": [c["tool"] for c in tools.calls],
        "llm_provider": "gemini" if used_llm else "deterministic_fallback",
    }
