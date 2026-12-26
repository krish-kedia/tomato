"""Concurrency and dispatch race integration tests (M3, M4, M8, batching, +20% 5-min boost)."""

import asyncio
from datetime import timedelta
from decimal import Decimal

import httpx
from sqlalchemy import select, update

from app.core.redis_client import get_redis
from app.db.models import DispatchOffer, Order, Rider, utcnow
from app.services.dispatch import process_dispatch_job
from app.services.geo import find_nearby_online_riders, rider_online_key
from tests.conftest import sign_webhook_payload


async def _make_ready_order(
    client: httpx.AsyncClient,
    *,
    cust_token: str,
    rest_id: str,
    rest_token: str,
    idem_key: str,
    delivery_lat: float = 12.9760,
    delivery_lng: float = 77.5990,
) -> dict:
    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": idem_key},
            json={
                "restaurant_id": rest_id,
                "items": [{"name": "Margherita Pizza", "quantity": 1}],
                "delivery_location": {"lat": delivery_lat, "lng": delivery_lng},
            },
        )
    ).json()
    raw, sig = sign_webhook_payload(
        {
            "id": f"evt_{idem_key}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"]},
        }
    )
    wh = await client.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig})
    assert wh.status_code == 200
    acc = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest_token}"},
        json={"status": "ACCEPTED"},
    )
    assert acc.status_code == 200
    ready = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest_token}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    return ready.json()


async def _wait_for_offers(
    client: httpx.AsyncClient,
    rider_id: str,
    rider_token: str,
    expected_min: int = 1,
    timeout: float = 5.0,
) -> list[dict]:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        resp = await client.get(
            f"/api/riders/{rider_id}/offers",
            headers={"Authorization": f"Bearer {rider_token}"},
        )
        assert resp.status_code == 200
        offers = resp.json()["offers"]
        if len(offers) >= expected_min:
            return offers
        await asyncio.sleep(0.08)
    raise AssertionError(f"Timed out waiting for {expected_min} offers for rider {rider_id}")


async def test_parallel_riders_accept_same_order_race(client: httpx.AsyncClient, db_session) -> None:
    """M8 Race 1: 5 riders receive broadcast; concurrent accept grants strictly 1 rider & discards rest."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 5,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    riders = actors["riders"]

    order = await _make_ready_order(
        client,
        cust_token=cust["token"],
        rest_id=rest["id"],
        rest_token=rest["token"],
        idem_key="race-1",
    )

    # All 5 nearby riders should receive the broadcast offer.
    rider_offers = await asyncio.gather(
        *[_wait_for_offers(client, r["id"], r["token"], expected_min=1) for r in riders]
    )
    offer_ids = [offers[0]["offer_id"] for offers in rider_offers]

    # Fire all 5 accept calls concurrently.
    results = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{r['id']}/offers/{oid}/accept",
                headers={"Authorization": f"Bearer {r['token']}"},
            )
            for r, oid in zip(riders, offer_ids, strict=True)
        ]
    )

    successes = [res for res in results if res.status_code == 200]
    conflicts = [res for res in results if res.status_code == 409]
    assert len(successes) == 1
    assert len(conflicts) == 4

    winner_id = successes[0].json()["rider_id"]
    db_order = await db_session.get(Order, order["id"])
    assert db_order is not None
    assert db_order.rider_id == winner_id

    # Remaining 4 offers must be DISCARDED and gone from GET /offers.
    discarded_cnt = len(
        (
            await db_session.scalars(
                select(DispatchOffer).where(
                    DispatchOffer.order_id == order["id"],
                    DispatchOffer.status == "DISCARDED",
                )
            )
        ).all()
    )
    assert discarded_cnt == 4

    for r in riders:
        rem = await client.get(
            f"/api/riders/{r['id']}/offers",
            headers={"Authorization": f"Bearer {r['token']}"},
        )
        assert rem.json()["offers"] == []


async def test_rider_capacity_race_never_exceeds_limit(client: httpx.AsyncClient, db_session) -> None:
    """M8 Race 2: 1 rider with capacity=2 races on 3 READY orders simultaneously; max 2 accepted."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider = actors["riders"][0]

    # Place 3 close orders so all 3 are batch-compatible for the rider.
    await asyncio.gather(
        _make_ready_order(
            client,
            cust_token=cust["token"],
            rest_id=rest["id"],
            rest_token=rest["token"],
            idem_key="cap-1",
            delivery_lat=12.9720,
            delivery_lng=77.5950,
        ),
        _make_ready_order(
            client,
            cust_token=cust["token"],
            rest_id=rest["id"],
            rest_token=rest["token"],
            idem_key="cap-2",
            delivery_lat=12.9722,
            delivery_lng=77.5952,
        ),
        _make_ready_order(
            client,
            cust_token=cust["token"],
            rest_id=rest["id"],
            rest_token=rest["token"],
            idem_key="cap-3",
            delivery_lat=12.9724,
            delivery_lng=77.5954,
        ),
    )

    offers = await _wait_for_offers(client, rider["id"], rider["token"], expected_min=3)
    assert len(offers) == 3

    accept_responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{o['offer_id']}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for o in offers
        ]
    )

    ok_count = sum(1 for r in accept_responses if r.status_code == 200)
    conflict_count = sum(1 for r in accept_responses if r.status_code == 409)
    assert ok_count == 2
    assert conflict_count == 1

    db_rider = await db_session.get(Rider, rider["id"])
    assert db_rider is not None
    assert db_rider.active_orders_count == 2


async def test_60s_silent_rider_excluded_and_5min_boost(client: httpx.AsyncClient, db_session) -> None:
    """M3 & M4: Expired TTL excludes rider from geo pool; >5 min unassigned boosts offering by 20%."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider = actors["riders"][0]

    redis = get_redis()
    # Simulate 60s silence by deleting the online TTL key.
    await redis.delete(rider_online_key(rider["id"]))
    online = await find_nearby_online_riders(redis, lat=12.9716, lng=77.5946, radius_km=10.0)
    assert online == []

    # Rider comes back online via location ping.
    ping = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.9718, "lng": 77.5948, "speed_kmh": 25.0},
    )
    assert ping.status_code == 200

    order = await _make_ready_order(
        client,
        cust_token=cust["token"],
        rest_id=rest["id"],
        rest_token=rest["token"],
        idem_key="boost-1",
    )
    base_offering = Decimal(str(order["delivery_offering"]))

    # Backdate ready_at by 310 seconds (> 5 minutes) and trigger worker pass.
    await db_session.execute(
        update(Order)
        .where(Order.id == order["id"])
        .values(ready_at=utcnow() - timedelta(seconds=310))
    )
    await db_session.commit()

    result = await process_dispatch_job(db=db_session, redis=redis, order_id=order["id"], attempt=5)
    assert result["boost_applied"] is True
    expected_boosted = float((base_offering * Decimal("1.20")).quantize(Decimal("0.01")))
    assert result["delivery_offering"] == expected_boosted

    offers = await _wait_for_offers(client, rider["id"], rider["token"], expected_min=1)
    assert offers[0]["offered_amount"] == expected_boosted
