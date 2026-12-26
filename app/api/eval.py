"""Eval test hook endpoint: POST /api/eval/actors (env-flagged)."""

import math
import random

import structlog
from fastapi import APIRouter, Depends, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.auth import seed_default_menu
from app.core.config import get_settings
from app.core.errors import AppError
from app.core.redis_client import get_redis
from app.core.security import create_access_token, hash_password
from app.db.models import Restaurant, Rider, User, new_id, utcnow
from app.db.session import get_db
from app.services.geo import seed_rider_locations_batch

router = APIRouter(prefix="/api/eval", tags=["Eval Hooks"])


class NearCoords(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=500)
    near: NearCoords
    rider_capacity: int = Field(default=2, ge=1, le=10)


class EvalRiderOut(BaseModel):
    id: str
    token: str
    capacity: int


class EvalActorTokenOut(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderOut]
    restaurants: list[EvalActorTokenOut]
    customers: list[EvalActorTokenOut]


def _jitter_coords(lat: float, lng: float, max_km: float = 1.2) -> tuple[float, float]:
    """Generate deterministic-range nearby coordinates within ~max_km of near."""
    radius_deg = (max_km / 111.0) * math.sqrt(random.random())
    theta = random.uniform(0.0, 2.0 * math.pi)
    d_lat = radius_deg * math.cos(theta)
    cos_lat = max(0.2, math.cos(math.radians(lat)))
    d_lng = (radius_deg * math.sin(theta)) / cos_lat
    return round(lat + d_lat, 6), round(lng + d_lng, 6)


@router.post("/actors", response_model=EvalActorsResponse, status_code=status.HTTP_201_CREATED)
async def create_eval_actors(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    """Provision riders, restaurants (with default menus), and customers near a coordinate."""
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="EVAL_HOOKS_DISABLED",
            message="Eval hooks are disabled; set ENABLE_EVAL_HOOKS=true to enable",
        )

    shared_pw_hash = hash_password("eval-actor-password")
    now = utcnow()
    redis = get_redis()

    riders_out: list[EvalRiderOut] = []
    rider_rows: list[Rider] = []
    rider_coords: list[tuple[str, float, float]] = []
    for idx in range(payload.riders):
        rid = new_id()
        rlat, rlng = _jitter_coords(payload.near.lat, payload.near.lng, max_km=1.0)
        db.add(
            User(
                id=rid,
                email=f"rider-{rid[:8]}-{idx}@eval.tomato.local",
                password_hash=shared_pw_hash,
                name=f"Eval Rider {idx + 1}",
                role="rider",
            )
        )
        rider_rows.append(
            Rider(
                id=rid,
                user_id=rid,
                name=f"Eval Rider {idx + 1}",
                capacity=payload.rider_capacity,
                active_orders_count=0,
                is_online=True,
                last_lat=rlat,
                last_lng=rlng,
                last_seen_at=now,
            )
        )
        rider_coords.append((rid, rlat, rlng))
        token = create_access_token(actor_id=rid, role="rider", entity_id=rid)
        riders_out.append(EvalRiderOut(id=rid, token=token, capacity=payload.rider_capacity))

    restaurants_out: list[EvalActorTokenOut] = []
    restaurant_rows: list[Restaurant] = []
    for idx in range(payload.restaurants):
        rest_id = new_id()
        rest_lat, rest_lng = _jitter_coords(payload.near.lat, payload.near.lng, max_km=0.8)
        db.add(
            User(
                id=rest_id,
                email=f"restaurant-{rest_id[:8]}-{idx}@eval.tomato.local",
                password_hash=shared_pw_hash,
                name=f"Eval Kitchen {idx + 1}",
                role="restaurant",
            )
        )
        restaurant_rows.append(
            Restaurant(
                id=rest_id,
                owner_user_id=rest_id,
                name=f"Eval Kitchen {idx + 1}",
                lat=rest_lat,
                lng=rest_lng,
            )
        )
        token = create_access_token(actor_id=rest_id, role="restaurant", entity_id=rest_id)
        restaurants_out.append(EvalActorTokenOut(id=rest_id, token=token))

    customers_out: list[EvalActorTokenOut] = []
    for idx in range(payload.customers):
        cust_id = new_id()
        db.add(
            User(
                id=cust_id,
                email=f"customer-{cust_id[:8]}-{idx}@eval.tomato.local",
                password_hash=shared_pw_hash,
                name=f"Eval Customer {idx + 1}",
                role="customer",
            )
        )
        token = create_access_token(actor_id=cust_id, role="customer", entity_id=cust_id)
        customers_out.append(EvalActorTokenOut(id=cust_id, token=token))

    # Flush parent User rows before inserting child Rider/Restaurant rows, then MenuItem rows.
    await db.flush()
    db.add_all(rider_rows)
    db.add_all(restaurant_rows)
    await db.flush()
    for rest in restaurant_rows:
        await seed_default_menu(db, rest.id)

    await db.commit()

    # Place seeded riders online in Redis GEO immediately after commit in one pipeline.
    try:
        await seed_rider_locations_batch(redis, entries=rider_coords)
    except Exception as exc:
        # Do not crash actor seeding if Redis is absent in unit test isolation; callers can ping later.
        structlog.get_logger(__name__).warning("eval_redis_seed_skipped", error=str(exc))

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
