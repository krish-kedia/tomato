"""Geospatial calculations, Redis GEO rider pool, 60s liveness, and dynamic ETA."""

import json
import math
import time
from typing import Any

import redis.asyncio as aioredis

from app.core.config import get_settings

RIDERS_GEO_KEY = "riders:geo"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"
EARTH_RADIUS_KM = 6371.0
ROAD_TORTUOSITY_FACTOR = 1.35


def rider_online_key(rider_id: str) -> str:
    return f"riders:online:{rider_id}"


def rider_active_orders_key(rider_id: str) -> str:
    return f"rider:active_orders:{rider_id}"


def order_route_meta_key(order_id: str) -> str:
    return f"order:route_meta:{order_id}"


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance in kilometers between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return 2.0 * EARTH_RADIUS_KM * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def compute_eta_seconds(
    *,
    status: str,
    pickup_lat: float,
    pickup_lng: float,
    delivery_lat: float,
    delivery_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    speed_kmh: float | None = None,
) -> int | None:
    """Estimate remaining delivery time in seconds based on order stage and live coords."""
    if status in {"DELIVERED", "CANCELLED"}:
        return 0

    settings = get_settings()
    raw_speed = speed_kmh if speed_kmh and speed_kmh > 0 else settings.default_city_speed_kmh
    eff_speed_kmh = max(12.0, min(45.0, raw_speed))

    if status == "PICKED_UP" and rider_lat is not None and rider_lng is not None:
        dist_km = haversine_km(rider_lat, rider_lng, delivery_lat, delivery_lng) * ROAD_TORTUOSITY_FACTOR
        return max(30, int((dist_km / eff_speed_kmh) * 3600))

    leg2_km = haversine_km(pickup_lat, pickup_lng, delivery_lat, delivery_lng) * ROAD_TORTUOSITY_FACTOR
    if rider_lat is not None and rider_lng is not None:
        leg1_km = haversine_km(rider_lat, rider_lng, pickup_lat, pickup_lng) * ROAD_TORTUOSITY_FACTOR
        handover_sec = 90 if status == "READY" else 360
        return max(60, int(((leg1_km + leg2_km) / eff_speed_kmh) * 3600) + handover_sec)

    prep_sec = 480 if status in {"PLACED", "ACCEPTED"} else 180
    return max(120, int((leg2_km / eff_speed_kmh) * 3600) + prep_sec)


async def ingest_rider_ping(
    redis: aioredis.Redis,
    *,
    rider_id: str,
    lat: float,
    lng: float,
    speed_kmh: float | None = None,
    heading: float | None = None,
    ttl_seconds: int | None = None,
    db_sync_interval_seconds: int | None = 15,
) -> tuple[list[str], bool]:
    """Store rider ping in Redis GEO + TTL, fetch active orders, and optionally claim DB sync lock."""
    settings = get_settings()
    ttl = ttl_seconds or settings.rider_offline_ttl_seconds
    now_ts = time.time()
    payload = json.dumps(
        {
            "lat": lat,
            "lng": lng,
            "speed_kmh": speed_kmh,
            "heading": heading,
            "ts": now_ts,
        }
    )

    pipe = redis.pipeline(transaction=False)
    pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
    pipe.set(rider_online_key(rider_id), payload, ex=ttl)
    pipe.zadd(RIDERS_LAST_SEEN_KEY, {rider_id: now_ts})
    pipe.smembers(rider_active_orders_key(rider_id))
    if db_sync_interval_seconds is not None:
        pipe.set(f"riders:db_sync:{rider_id}", "1", ex=db_sync_interval_seconds, nx=True)
    results = await pipe.execute()

    smembers_idx = 3 if db_sync_interval_seconds is None else -2
    active_orders = results[smembers_idx] or set()
    should_sync_db = bool(results[-1]) if db_sync_interval_seconds is not None else False
    return sorted(str(oid) for oid in active_orders), should_sync_db


async def update_rider_location(
    redis: aioredis.Redis,
    *,
    rider_id: str,
    lat: float,
    lng: float,
    speed_kmh: float | None = None,
    heading: float | None = None,
    ttl_seconds: int | None = None,
) -> list[str]:
    """Store rider ping in Redis GEO + 60s TTL key and return active order IDs."""
    active_orders, _ = await ingest_rider_ping(
        redis,
        rider_id=rider_id,
        lat=lat,
        lng=lng,
        speed_kmh=speed_kmh,
        heading=heading,
        ttl_seconds=ttl_seconds,
        db_sync_interval_seconds=None,
    )
    return active_orders


async def seed_rider_locations_batch(
    redis: aioredis.Redis,
    *,
    entries: list[tuple[str, float, float]],
    ttl_seconds: int | None = None,
) -> None:
    """Batch-seed multiple riders into Redis GEO and online TTL keys in one pipeline."""
    if not entries:
        return
    settings = get_settings()
    ttl = ttl_seconds or settings.rider_offline_ttl_seconds
    now_ts = time.time()
    pipe = redis.pipeline(transaction=False)
    for rider_id, lat, lng in entries:
        payload = json.dumps(
            {"lat": lat, "lng": lng, "speed_kmh": None, "heading": None, "ts": now_ts}
        )
        pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
        pipe.set(rider_online_key(rider_id), payload, ex=ttl)
        pipe.zadd(RIDERS_LAST_SEEN_KEY, {rider_id: now_ts})
    await pipe.execute()


async def get_rider_live_state(redis: aioredis.Redis, rider_id: str) -> dict[str, Any] | None:
    """Return rider's live state if online (within 60s TTL), else None."""
    raw = await redis.get(rider_online_key(rider_id))
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


async def find_nearby_online_riders(
    redis: aioredis.Redis,
    *,
    lat: float,
    lng: float,
    radius_km: float,
) -> list[tuple[str, float, dict[str, Any]]]:
    """Find online riders sorted by distance, pruning any whose 60s TTL expired."""
    candidates = await redis.geosearch(
        name=RIDERS_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        withdist=True,
    )
    if not candidates:
        return []

    rider_ids = [str(rid) for rid, _ in candidates]
    online_raw = await redis.mget([rider_online_key(rid) for rid in rider_ids])

    live: list[tuple[str, float, dict[str, Any]]] = []
    stale_ids: list[str] = []
    for (rid, dist_km), raw in zip(candidates, online_raw, strict=True):
        rid_str = str(rid)
        if not raw:
            stale_ids.append(rid_str)
            continue
        try:
            state = json.loads(raw)
        except json.JSONDecodeError:
            state = {"lat": lat, "lng": lng}
        live.append((rid_str, float(dist_km), state))

    if stale_ids:
        pipe = redis.pipeline(transaction=False)
        pipe.zrem(RIDERS_GEO_KEY, *stale_ids)
        pipe.zrem(RIDERS_LAST_SEEN_KEY, *stale_ids)
        await pipe.execute()

    return live


async def count_zone_online_riders(
    redis: aioredis.Redis, *, lat: float, lng: float, radius_km: float = 3.0
) -> int:
    """Count currently online riders inside a local zone."""
    return len(await find_nearby_online_riders(redis, lat=lat, lng=lng, radius_km=radius_km))


async def cache_order_route_meta(
    redis: aioredis.Redis,
    *,
    order_id: str,
    status: str,
    pickup_lat: float,
    pickup_lng: float,
    delivery_lat: float,
    delivery_lng: float,
    rider_id: str | None = None,
) -> None:
    """Cache lightweight route geometry in Redis so 5s location pings need zero DB reads."""
    key = order_route_meta_key(order_id)
    mapping = {
        "status": status,
        "pickup_lat": str(pickup_lat),
        "pickup_lng": str(pickup_lng),
        "delivery_lat": str(delivery_lat),
        "delivery_lng": str(delivery_lng),
        "rider_id": rider_id or "",
    }
    pipe = redis.pipeline(transaction=False)
    pipe.hset(key, mapping=mapping)
    pipe.expire(key, 60 * 60 * 6)
    if rider_id:
        if status in {"DELIVERED", "CANCELLED"}:
            pipe.srem(rider_active_orders_key(rider_id), order_id)
        else:
            pipe.sadd(rider_active_orders_key(rider_id), order_id)
            pipe.expire(rider_active_orders_key(rider_id), 60 * 60 * 6)
    await pipe.execute()
