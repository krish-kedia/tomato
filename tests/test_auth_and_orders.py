"""Integration tests for M1 (auth/errors), M2 (state machine/idempotency/refunds), and M6 (payments)."""

import asyncio
from datetime import timedelta

import httpx
from sqlalchemy import update

from app.db.models import Order, utcnow
from tests.conftest import sign_webhook_payload


async def _seed_actors(client: httpx.AsyncClient, riders: int = 2, restaurants: int = 1, customers: int = 1):
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


async def test_consistent_error_format_and_rbac(client: httpx.AsyncClient) -> None:
    # Unauthenticated request returns standard error envelope.
    unauth = await client.get("/api/orders/does-not-exist")
    assert unauth.status_code == 401
    body = unauth.json()
    assert set(body.keys()) == {"error"}
    assert body["error"]["code"] == "AUTHENTICATION_REQUIRED"
    assert "request_id" in body["error"]

    # Validation error returns standard error envelope.
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    cust_token = actors["customers"][0]["token"]
    bad_order = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": "bad-1"},
        json={"restaurant_id": actors["restaurants"][0]["id"], "items": [], "delivery_location": {"lat": 999, "lng": 0}},
    )
    assert bad_order.status_code == 422
    assert bad_order.json()["error"]["code"] == "VALIDATION_ERROR"

    # Rider cannot create an order (RBAC).
    rider_token = actors["riders"][0]["token"]
    forbidden = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {rider_token}", "Idempotency-Key": "forb-1"},
        json={
            "restaurant_id": actors["restaurants"][0]["id"],
            "items": [{"name": "Margherita Pizza", "quantity": 1}],
            "delivery_location": {"lat": 12.98, "lng": 77.60},
        },
    )
    assert forbidden.status_code == 403
    assert forbidden.json()["error"]["code"] == "INSUFFICIENT_ROLE"


async def test_idempotent_order_creation_and_payment_gating(client: httpx.AsyncClient) -> None:
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    cust_token = actors["customers"][0]["token"]
    rest = actors["restaurants"][0]

    menu_resp = await client.get(f"/api/restaurants/{rest['id']}/menu")
    assert menu_resp.status_code == 200
    menu = menu_resp.json()
    assert len(menu) >= 1

    order_payload = {
        "restaurant_id": rest["id"],
        "items": [{"menu_item_id": menu[0]["id"], "quantity": 2}],
        "delivery_location": {"lat": 12.9816, "lng": 77.6046},
    }

    # Parallel duplicate creation with identical Idempotency-Key must produce one order.
    r1, r2 = await asyncio.gather(
        client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": "idem-abc-1"},
            json=order_payload,
        ),
        client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": "idem-abc-1"},
            json=order_payload,
        ),
    )
    assert r1.status_code == 201
    assert r2.status_code == 201
    assert r1.json()["id"] == r2.json()["id"]
    order = r1.json()
    assert order["status"] == "PLACED"
    assert order["total"] > 0

    # Same key with different payload must return 409 conflict.
    diff_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": "idem-abc-1"},
        json={**order_payload, "items": [{"menu_item_id": menu[0]["id"], "quantity": 3}]},
    )
    assert diff_resp.status_code == 409
    assert diff_resp.json()["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"

    # Restaurant CANNOT accept before payment succeeds.
    before_pay = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert before_pay.status_code == 409
    assert before_pay.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Signed payment webhook unlocks acceptance while keeping status PLACED.
    wh_payload = {
        "id": "evt_pay_1",
        "type": "payment.succeeded",
        "data": {"order_id": order["id"], "amount": order["total"]},
    }
    raw_body, sig = sign_webhook_payload(wh_payload)
    wh_resp = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )
    assert wh_resp.status_code == 200
    assert wh_resp.json()["status"] == "PLACED"
    assert wh_resp.json()["payment_status"] == "SUCCEEDED"

    # Replay webhook must be idempotent.
    wh_replay = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )
    assert wh_replay.status_code == 200
    assert wh_replay.json()["idempotent_replay"] is True

    # Now restaurant can accept.
    accepted = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert accepted.status_code == 200
    assert accepted.json()["status"] == "ACCEPTED"


async def test_cancellation_120s_refund_rule(client: httpx.AsyncClient, db_session) -> None:
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    cust_token = actors["customers"][0]["token"]
    rest = actors["restaurants"][0]

    # Order 1: cancelled within 120s -> FULL_REFUND.
    o1 = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": "cancel-1"},
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Margherita Pizza", "quantity": 1}],
                "delivery_location": {"lat": 12.98, "lng": 77.60},
            },
        )
    ).json()
    raw1, sig1 = sign_webhook_payload(
        {"id": "evt_c1", "type": "payment.succeeded", "data": {"order_id": o1["id"], "amount": o1["total"]}}
    )
    await client.post("/api/payments/webhook", content=raw1, headers={"X-Signature": sig1})

    c1 = await client.post(
        f"/api/orders/{o1['id']}/status",
        headers={"Authorization": f"Bearer {cust_token}"},
        json={"status": "CANCELLED", "reason": "Changed mind"},
    )
    assert c1.status_code == 200
    assert c1.json()["refund_status"] == "FULL_REFUND"
    assert c1.json()["refund_amount"] == o1["total"]

    # Order 2: placed >120s ago -> NO_REFUND on customer cancel.
    o2 = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": "cancel-2"},
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Classic Veg Burger", "quantity": 1}],
                "delivery_location": {"lat": 12.98, "lng": 77.60},
            },
        )
    ).json()
    raw2, sig2 = sign_webhook_payload(
        {"id": "evt_c2", "type": "payment.succeeded", "data": {"order_id": o2["id"], "amount": o2["total"]}}
    )
    await client.post("/api/payments/webhook", content=raw2, headers={"X-Signature": sig2})

    await db_session.execute(
        update(Order)
        .where(Order.id == o2["id"])
        .values(created_at=utcnow() - timedelta(seconds=150))
    )
    await db_session.commit()

    c2 = await client.post(
        f"/api/orders/{o2['id']}/status",
        headers={"Authorization": f"Bearer {cust_token}"},
        json={"status": "CANCELLED", "reason": "Late cancel"},
    )
    assert c2.status_code == 200
    assert c2.json()["refund_status"] == "NO_REFUND"
    assert c2.json()["refund_amount"] == 0.0
