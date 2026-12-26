"""Integration tests for M5 (SSE live tracking + ETA) and M7 (AI support + delay classification)."""

import asyncio
import json
import socket
from datetime import timedelta

import httpx
import uvicorn
from sqlalchemy import update

from app.db.models import Order, utcnow
from app.main import create_app
from tests.conftest import sign_webhook_payload


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def test_sse_live_tracking_and_eta_updates(clean_state) -> None:
    """Test live SSE chunk streaming over real HTTP/1.1 TCP via Uvicorn."""
    port = _free_port()
    app = create_app()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve())

    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=30.0) as live:
            for _ in range(50):
                try:
                    h = await live.get("/health")
                    if h.status_code == 200:
                        break
                except httpx.ConnectError:
                    pass
                await asyncio.sleep(0.1)

            actors = (
                await live.post(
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

            order = (
                await live.post(
                    "/api/orders",
                    headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "sse-1"},
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": "Margherita Pizza", "quantity": 1}],
                        "delivery_location": {"lat": 12.9900, "lng": 77.6100},
                    },
                )
            ).json()

            raw, sig = sign_webhook_payload(
                {
                    "id": "evt_sse_1",
                    "type": "payment.succeeded",
                    "data": {"order_id": order["id"], "amount": order["total"]},
                }
            )
            await live.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig})
            await live.post(
                f"/api/orders/{order['id']}/status",
                headers={"Authorization": f"Bearer {rest['token']}"},
                json={"status": "ACCEPTED"},
            )

            async with live.stream(
                "GET",
                f"/api/orders/{order['id']}/track",
                headers={"Authorization": f"Bearer {cust['token']}"},
            ) as stream:
                assert stream.status_code == 200
                lines_iter = stream.aiter_lines()

                event_data = None
                async for line in lines_iter:
                    if line.startswith("data: "):
                        event_data = json.loads(line[6:])
                        break
                assert event_data is not None
                assert event_data["order_id"] == order["id"]
                assert event_data["status"] == "ACCEPTED"

                await live.post(
                    f"/api/orders/{order['id']}/status",
                    headers={"Authorization": f"Bearer {rest['token']}"},
                    json={"status": "READY"},
                )

                offer_id = None
                for _ in range(40):
                    offers_resp = await live.get(
                        f"/api/riders/{rider['id']}/offers",
                        headers={"Authorization": f"Bearer {rider['token']}"},
                    )
                    if offers_resp.json()["offers"]:
                        offer_id = offers_resp.json()["offers"][0]["offer_id"]
                        break
                    await asyncio.sleep(0.15)
                assert offer_id is not None

                await live.post(
                    f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                )
                await live.post(
                    f"/api/orders/{order['id']}/status",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                    json={"status": "PICKED_UP"},
                )
                await live.post(
                    f"/api/riders/{rider['id']}/location",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                    json={"lat": 12.9850, "lng": 77.6050, "speed_kmh": 30.0},
                )
                await live.post(
                    f"/api/orders/{order['id']}/status",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                    json={"status": "DELIVERED"},
                )

                seen_statuses: list[str] = []
                seen_locations: list[dict] = []
                async for line in lines_iter:
                    if line.startswith("data: "):
                        payload = json.loads(line[6:])
                        if "status" in payload:
                            seen_statuses.append(payload["status"])
                        if payload.get("rider_location"):
                            seen_locations.append(payload["rider_location"])
                        if payload.get("status") == "DELIVERED":
                            break

                assert "DELIVERED" in seen_statuses
                assert any(abs(loc["lat"] - 12.9850) < 1e-4 for loc in seen_locations)
    finally:
        server.should_exit = True
        await server_task


async def test_ai_support_tool_calls_and_delay_classification(
    client: httpx.AsyncClient, db_session
) -> None:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 0,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
            },
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "ai-1"},
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Paneer Tikka Bowl", "quantity": 1}],
                "delivery_location": {"lat": 12.98, "lng": 77.60},
            },
        )
    ).json()
    raw, sig = sign_webhook_payload(
        {
            "id": "evt_ai_1",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"]},
        }
    )
    await client.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig})
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )

    # Backdate ready_at by 180s with zero riders online -> DISPATCH_NO_RIDER.
    await db_session.execute(
        update(Order)
        .where(Order.id == order["id"])
        .values(ready_at=utcnow() - timedelta(seconds=180))
    )
    await db_session.commit()

    ask_resp = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": order["id"], "question": "Where is my order and why is it late?"},
    )
    assert ask_resp.status_code == 200
    data = ask_resp.json()
    assert data["status"] == "READY"
    assert data["delay_classification"] == "DISPATCH_NO_RIDER"
    assert "get_order_snapshot" in data["tool_calls"]
    assert "classify_order_delay" in data["tool_calls"]
    assert "READY" in data["answer"]

    # Ops delay endpoint exposes classified delay logs to restaurant/admin.
    ops_resp = await client.get(
        "/api/ops/delays",
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert ops_resp.status_code == 200
    assert any(
        d["order_id"] == order["id"] and d["classification"] == "DISPATCH_NO_RIDER"
        for d in ops_resp.json()["delays"]
    )
