"""M9 Simulator: creates 200 orders and 100 moving riders (5s pings) against live Tomato API."""

import argparse
import asyncio
import hashlib
import hmac
import json
import math
import random
import statistics
import time
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

import httpx


@dataclass
class SimRider:
    id: str
    token: str
    capacity: int
    lat: float
    lng: float
    assigned_orders: dict[str, dict[str, Any]] = field(default_factory=dict)


def sign_webhook(payload: dict[str, Any], secret: str) -> tuple[bytes, str]:
    raw = json.dumps(payload, separators=(",", ":")).encode()
    t = int(time.time())
    v1 = hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    return raw, f"t={t},v1={v1}"


def move_towards(lat1: float, lng1: float, lat2: float, lng2: float, step_deg: float = 0.002) -> tuple[float, float, bool]:
    dlat = lat2 - lat1
    dlng = lng2 - lng1
    dist = math.hypot(dlat, dlng)
    if dist <= step_deg:
        return lat2, lng2, True
    ratio = step_deg / dist
    return lat1 + dlat * ratio, lng1 + dlng * ratio, False


async def run_simulation(
    *,
    base_url: str,
    num_orders: int = 200,
    num_riders: int = 100,
    webhook_secret: str = "whsec_aiopen_r2_test",
) -> None:
    limits = httpx.Limits(max_connections=150, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        print(f"Seeding {num_riders} riders, 15 restaurants, 50 customers...")
        eval_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": 15,
                "customers": 50,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
        eval_resp.raise_for_status()
        actors = eval_resp.json()

        riders = [
            SimRider(
                id=r["id"],
                token=r["token"],
                capacity=r["capacity"],
                lat=12.9716 + random.uniform(-0.01, 0.01),
                lng=77.5946 + random.uniform(-0.01, 0.01),
            )
            for r in actors["riders"]
        ]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        # Fetch menus once per restaurant.
        menus: dict[str, list[dict[str, Any]]] = {}
        for rest in restaurants:
            m = await client.get(f"/api/restaurants/{rest['id']}/menu")
            m.raise_for_status()
            menus[rest["id"]] = m.json()

        order_records: dict[str, dict[str, Any]] = {}
        assignment_latencies: list[float] = []
        accepted_counts_by_order: dict[str, int] = {}
        accepted_counts_by_rider: dict[str, int] = {}
        ping_count = 0
        stop_flag = asyncio.Event()
        run_id = uuid4().hex[:8]

        async def rider_loop(rider: SimRider) -> None:
            nonlocal ping_count
            await asyncio.sleep(random.uniform(0.0, 4.5))
            while not stop_flag.is_set():
                # 1. Move rider if handling assigned orders, else patrol near city center.
                if rider.assigned_orders:
                    oid, odata = next(iter(rider.assigned_orders.items()))
                    if odata["status"] == "READY":
                        target = odata["pickup_location"]
                        nlat, nlng, arrived = move_towards(rider.lat, rider.lng, target["lat"], target["lng"], step_deg=0.008)
                        rider.lat, rider.lng = nlat, nlng
                        if arrived:
                            pu = await client.post(
                                f"/api/orders/{oid}/status",
                                headers={"Authorization": f"Bearer {rider.token}"},
                                json={"status": "PICKED_UP"},
                            )
                            if pu.status_code == 200:
                                odata["status"] = "PICKED_UP"
                    elif odata["status"] == "PICKED_UP":
                        target = odata["delivery_location"]
                        nlat, nlng, arrived = move_towards(rider.lat, rider.lng, target["lat"], target["lng"], step_deg=0.008)
                        rider.lat, rider.lng = nlat, nlng
                        if arrived:
                            dlv = await client.post(
                                f"/api/orders/{oid}/status",
                                headers={"Authorization": f"Bearer {rider.token}"},
                                json={"status": "DELIVERED"},
                            )
                            if dlv.status_code == 200:
                                rider.assigned_orders.pop(oid, None)
                                if oid in order_records:
                                    order_records[oid]["status"] = "DELIVERED"
                else:
                    rider.lat += random.uniform(-0.0005, 0.0005)
                    rider.lng += random.uniform(-0.0005, 0.0005)

                # 2. Send 5s location ping.
                loc_resp = await client.post(
                    f"/api/riders/{rider.id}/location",
                    headers={"Authorization": f"Bearer {rider.token}"},
                    json={"lat": rider.lat, "lng": rider.lng, "speed_kmh": 28.0},
                )
                if loc_resp.status_code == 200:
                    ping_count += 1

                # 3. Check offers and try accepting until one succeeds or offers are exhausted.
                if len(rider.assigned_orders) < rider.capacity:
                    off_resp = await client.get(
                        f"/api/riders/{rider.id}/offers",
                        headers={"Authorization": f"Bearer {rider.token}"},
                    )
                    if off_resp.status_code == 200:
                        offers_list = off_resp.json().get("offers", [])
                        for offer in offers_list[:15]:
                            acc = await client.post(
                                f"/api/riders/{rider.id}/offers/{offer['offer_id']}/accept",
                                headers={"Authorization": f"Bearer {rider.token}"},
                            )
                            if acc.status_code == 200:
                                payload = acc.json()
                                ord_obj = payload["order"]
                                rider.assigned_orders[ord_obj["id"]] = ord_obj
                                if ord_obj["id"] in order_records:
                                    accepted_counts_by_order[ord_obj["id"]] = (
                                        accepted_counts_by_order.get(ord_obj["id"], 0) + 1
                                    )
                                accepted_counts_by_rider[rider.id] = (
                                    accepted_counts_by_rider.get(rider.id, 0) + 1
                                )
                                rec = order_records.get(ord_obj["id"])
                                if rec and rec.get("ready_ts"):
                                    assignment_latencies.append(time.monotonic() - rec["ready_ts"])
                                break

                await asyncio.sleep(5.0)

        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]
        await asyncio.sleep(1.5)

        sem = asyncio.Semaphore(10)

        async def submit_order(idx: int) -> None:
            async with sem:
                cust = customers[idx % len(customers)]
                rest = restaurants[idx % len(restaurants)]
                item = random.choice(menus[rest["id"]])
                dlat = 12.9716 + random.uniform(-0.015, 0.015)
                dlng = 77.5946 + random.uniform(-0.015, 0.015)

                create_r = await client.post(
                    "/api/orders",
                    headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"sim-{run_id}-{idx}"},
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"menu_item_id": item["id"], "quantity": random.randint(1, 2)}],
                        "delivery_location": {"lat": dlat, "lng": dlng},
                    },
                )
                create_r.raise_for_status()
                ord_data = create_r.json()
                oid = ord_data["id"]

                raw, sig = sign_webhook(
                    {"id": f"evt_sim_{run_id}_{idx}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": ord_data["total"]}},
                    secret=webhook_secret,
                )
                wh = await client.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig})
                wh.raise_for_status()

                await client.post(
                    f"/api/orders/{oid}/status",
                    headers={"Authorization": f"Bearer {rest['token']}"},
                    json={"status": "ACCEPTED"},
                )
                await asyncio.sleep(random.uniform(0.1, 0.5))
                ready_r = await client.post(
                    f"/api/orders/{oid}/status",
                    headers={"Authorization": f"Bearer {rest['token']}"},
                    json={"status": "READY"},
                )
                ready_r.raise_for_status()
                order_records[oid] = {**ready_r.json(), "ready_ts": time.monotonic()}

        print(f"Creating and dispatching {num_orders} orders...")
        t_start = time.monotonic()
        await asyncio.gather(*[submit_order(i) for i in range(num_orders)])

        # Wait up to 120s for riders to deliver all 200 orders.
        wait_deadline = time.monotonic() + 120.0
        while time.monotonic() < wait_deadline:
            delivered = sum(1 for r in order_records.values() if r["status"] == "DELIVERED")
            if delivered >= num_orders:
                break
            await asyncio.sleep(2.0)

        stop_flag.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

        delivered_cnt = sum(1 for r in order_records.values() if r["status"] == "DELIVERED")
        dup_assignments = sum(1 for cnt in accepted_counts_by_order.values() if cnt > 1)
        p50 = statistics.median(assignment_latencies) if assignment_latencies else 0.0
        p95 = (
            sorted(assignment_latencies)[int(0.95 * (len(assignment_latencies) - 1))]
            if assignment_latencies
            else 0.0
        )
        elapsed = time.monotonic() - t_start
        print("\n=== Tomato Simulation Report ===")
        print(f"Orders created:        {len(order_records)} / {num_orders}")
        print(f"Orders assigned:       {len(accepted_counts_by_order)} / {num_orders}")
        print(f"Orders delivered:      {delivered_cnt} / {num_orders}")
        print(f"Duplicate assignments: {dup_assignments}")
        print(f"Location pings sent:   {ping_count}")
        print(f"Assign latency p50:    {p50:.2f}s")
        print(f"Assign latency p95:    {p95:.2f}s")
        print(f"Total elapsed:         {elapsed:.2f}s")


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato 200-order / 100-rider load simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()
    asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_orders=args.orders,
            num_riders=args.riders,
            webhook_secret=args.webhook_secret,
        )
    )


if __name__ == "__main__":
    main()
