# Architecture — Tomato Delivery Backend

Tomato is designed to handle ~50,000 orders/day (~0.6–5 orders/sec average, bursty meal peaks) with sub-second offer generation, strict single-winner concurrency safety, real-time customer tracking, and grounded AI support.

---

## System Overview Diagram

```mermaid
flowchart TD
    Client["Customers / Restaurants / Riders / Ops"] --> RL["RateLimitMiddleware (Redis Sliding Window ZSET)"]
    RL --> Auth["JWT Auth & RBAC (customer, restaurant, rider, admin)"]

    Auth --> OrdersAPI["Order API (/api/orders, /api/payments/webhook)"]
    Auth --> RidersAPI["Rider API (/api/riders/:id/location, /offers, /accept)"]
    Auth --> TrackAPI["Live Tracking SSE (GET /api/orders/:id/track)"]
    Auth --> SupportAPI["AI Support & Ops (/api/support/ask, /api/ops/delays)"]

    OrdersAPI -->|PLACED / ACCEPTED / READY / CANCELLED| PG[("Neon Postgres (ACID + Row Locks)")]
    OrdersAPI -->|On READY transition: publish job| Queue{"Queue Bus (queue_bus.py)"}

    Queue -->|Production VERCEL=1| VQ["Vercel Queues (topic: dispatch)"]
    Queue -->|Local Redis Mode| RS["Redis Streams + Delayed ZSET"]

    VQ --> Sub["dispatch_subscriber.py (@subscribe push worker)"]
    RS --> LocalW["local_worker.py (Async Stream Consumer + Reaper)"]

    Sub --> Dispatch["Dispatch Engine (dispatch.py)"]
    LocalW --> Dispatch

    RidersAPI -->|5s Pings: GEOADD + EX 60 TTL + DB throttle| Redis[("Upstash Redis (GEO, Pub/Sub, Streams)")]
    Dispatch -->|GEOSEARCH + TTL Filter| Redis
    Dispatch -->|Broadcast Wave + 5-min Boost| PG

    RidersAPI -->|Accept Offer (FOR UPDATE: Order -> Rider -> Offer)| PG
    RidersAPI -->|Active Order Pings: Pipelined PUBLISH| Redis
    Redis -->|Pub/Sub channel order:track:id| TrackAPI

    SupportAPI -->|5 Live Lookup Tools| Gemini["Google Gemini (gemini-3.5-flash-lite) / Fallback"]
    Gemini --> PG
    Gemini --> Redis
```

---

## Order Lifecycle & Async Dispatch Flow

```mermaid
sequenceDiagram
    participant C as Customer
    participant W as Payment Webhook
    participant R as Restaurant
    participant API as Order API
    participant Q as Async Queue (Vercel / Redis)
    participant D as Dispatch Worker
    participant K as Rider (Courier)

    C->>API: POST /api/orders (Idempotency-Key)
    API-->>C: 201 Created (status: PLACED, server-computed total)

    W->>API: POST /api/payments/webhook (X-Signature HMAC-SHA256)
    API-->>W: 200 OK (payment_status: SUCCEEDED, idempotent)

    R->>API: POST /api/orders/:id/status (ACCEPTED)
    API-->>R: 200 OK (status: ACCEPTED; allowed only if paid)

    R->>API: POST /api/orders/:id/status (READY)
    API->>Q: enqueue_dispatch(order_id, attempt=1)
    API-->>R: 200 OK (returns immediately without inline dispatch)

    Q->>D: Deliver job (topic: dispatch)
    D->>D: Filter online riders (Redis GEO + 60s TTL + batching)
    D->>D: Create wave PENDING offers (30s TTL; +20% boost at >=300s)

    K->>API: GET /api/riders/:id/offers
    K->>API: POST /api/riders/:id/offers/:offerId/accept
    Note over API: FOR UPDATE lock order: Order -> Rider -> DispatchOffer
    API-->>K: 200 OK (winner assigned; other PENDING offers DISCARDED)
    Note over API: Concurrent losers receive 409 Conflict

    K->>API: POST /api/riders/:id/location (every 5s)
    API-->>C: SSE update events with dynamic leg-aware ETA
    K->>API: POST /api/orders/:id/status (PICKED_UP -> DELIVERED)
```

---

## Data Model

### PostgreSQL Schema (`app/db/models.py` + Alembic `0001`–`0003`)

| Table | Purpose & Key Columns | Constraints & Indexes |
| :--- | :--- | :--- |
| `users` | Auth identities (`id`, `email`, `password_hash`, `name`, `role`) | Unique `email`; indexed `role` (`customer`, `restaurant`, `rider`, `admin`) |
| `restaurants` | Kitchen profiles (`id`, `owner_user_id`, `name`, `lat`, `lng`, `prep_time_minutes`) | FK -> `users.id` (unique per owner) |
| `menu_items` | Server-authoritative item prices (`id`, `restaurant_id`, `name`, `unit_price` `NUMERIC(10,2)`, `is_available`) | FK -> `restaurants.id` (`CASCADE`) |
| `riders` | Courier state (`id`, `user_id`, `capacity`, `active_orders_count`, `is_online`, `last_lat`, `last_lng`, `last_seen_at`) | `CHECK (capacity >= 1)`, `CHECK (active_orders_count >= 0)`, `CHECK (active_orders_count <= capacity)` |
| `orders` | Core order state machine (`status`, `payment_status`, `refund_status`, `refund_amount`, `subtotal`, `delivery_fee`, `total`, `base_delivery_offering`, `delivery_offering`, `boost_applied`, `surge_multiplier`, pickup/delivery coords, `eta_seconds`, lifecycle timestamps) | FKs -> `users.id`, `restaurants.id`, `riders.id` (nullable); indexed `status`, `customer_id`, `restaurant_id`, `rider_id` |
| `order_items` | Snapshot of priced items (`order_id`, `menu_item_id`, `name`, `quantity`, `unit_price`, `line_total`) | FKs -> `orders.id` (`CASCADE`), `menu_items.id` |
| `dispatch_offers` | Per-rider offers (`order_id`, `rider_id`, `status`, `offered_amount`, `is_batched`, `distance_km`, `expires_at`) | Partial unique index `uq_pending_offer_order_rider` (`WHERE status = 'PENDING'`); composite index `ix_dispatch_offers_rider_status_exp` on `(rider_id, status, expires_at)` |
| `idempotency_keys` | Atomic `Idempotency-Key` storage (`actor_id`, `key`, `request_hash`, `response_status`, `response_body`, `order_id`) | Unique `(actor_id, key)` (`uq_idempotency_actor_key`) |
| `payment_events` | Payment webhook deduplication (`event_id`, `event_type`, `order_id`, `amount`, `payload_hash`, `processed_at`) | PK on `event_id` for `ON CONFLICT DO NOTHING` idempotency |
| `order_events` | Immutable audit log (`order_id`, `event_type`, `actor_role`, `actor_id` `VARCHAR(128)`, `details` `JSON`) | FK -> `orders.id` (`CASCADE`); indexed `order_id`, `created_at` |
| `order_delay_logs` | Persisted AI support ops delay diagnostics (`order_id`, `classification`, `reason`, `question`, `details` `JSON`) | FK -> `orders.id` (`CASCADE`); indexed `classification`, `created_at` |

### Redis Data Structures (`app/services/geo.py`, `queue_bus.py`, `tracking.py`, `rate_limit.py`)

- `riders:geo` (**GEO Set**): Active rider `(lng, lat)` positions updated on every 5s ping via `GEOADD` and queried via `GEOSEARCH ... ASC`.
- `riders:online:{rider_id}` (**String + `EX 60`**): JSON payload `{lat, lng, speed_kmh, heading, ts}` acting as the native 60s offline expiry mechanism.
- `riders:last_seen` (**Sorted Set**): Timestamp index enabling the background reaper to prune expired riders and mark Postgres `is_online=false`.
- `riders:db_sync:{rider_id}` (**String + `EX 15 NX`**): Throttles Postgres `riders` coordinate syncs to at most once every 15s per rider while keeping Redis updated every 5s.
- `rider:active_orders:{rider_id}` (**Set**) & `order:route_meta:{order_id}` (**Hash**): Cached pickup/dropoff geometry so 5s location pings recalculate ETA and publish SSE updates with zero Postgres reads.
- `order:track:{order_id}` (**Pub/Sub Channel**): Real-time broadcast stream consumed by connected `GET /api/orders/:id/track` SSE streams.
- `tomato:dispatch:stream` (**Stream**) & `tomato:dispatch:delayed` (**ZSET**): Local async dispatch queue & delayed re-broadcast scheduler when `QUEUE_BACKEND` resolves to `redis`.
- `rl:{bucket}:{subject}` (**ZSET**): Atomic Lua sliding-window rate-limiter buckets (`rider_loc`, `ai_support`, `auth`, `api`).

---

## Key Architectural Choices & Trade-offs

1. **PostgreSQL Row Locking vs. Redis-Only Distributed Locks on Offer Acceptance**
   - *Choice*: `accept_offer_atomic` performs an unlocked joined pre-check (`DispatchOffer` + `Order` + `Rider`) to fast-fail stale offers, fetches Redis rider coordinates beforehand, and then acquires canonical `SELECT ... FOR UPDATE` locks strictly ordered **`Order -> Rider -> DispatchOffer`** with immediate bailouts after each lock.
   - *Trade-off*: Slightly higher single-accept database latency than an optimistic Redis `SET NX` lease, but eliminates split-brain bugs between Postgres order ownership and rider carry capacity (`active_orders_count <= capacity`) and guarantees deadlock-free execution under parallel bursts.

2. **Broadcast Wave Dispatch + Top-Ups vs. Sequential Single-Rider Locking**
   - *Choice*: Wave 1 broadcasts to up to 15 nearest free riders (`30s` offer TTL), prioritizes `active_orders_count == 0` riders ahead of batched `active_orders_count == 1` riders (pickup separation `<= 2.5 km`, dropoff `<= 3.5 km` or `4.5 km` under surge), runs ~9s `ON CONFLICT DO NOTHING` top-ups (filling newly freed riders without extending existing 30s `expires_at` deadlines), expands waves on retry (`35 -> 60/70 -> 100`), and applies a one-time `+20%` offering boost after `300s` unassigned.
   - *Trade-off*: Produces occasional `409 Conflict` responses when multiple nearby riders race for the same offer, in exchange for dramatically faster pickup assignment than waiting 30s per individual rider timeout.

3. **SSE (`GET /api/orders/:id/track`) over Redis Pub/Sub vs. Stateful WebSockets**
   - *Choice*: Server-Sent Events backed by Redis Pub/Sub (`snapshot`, `update`, `terminal`, `reconnect`, keepalives) with `?token=` query support for browser `EventSource`.
   - *Trade-off*: Unidirectional server-to-client streaming rather than bidirectional sockets, but runs natively on Vercel Functions (Fluid Compute, `maxDuration=300`, refreshing gracefully at 270s) without sticky WebSocket infrastructure, since riders already push telemetry over standard HTTP `POST /api/riders/:id/location`.

4. **Redis GEO + Throttled Postgres Writes vs. PostGIS on Every 5s Ping**
   - *Choice*: Every 5s ping hits one non-transactional Redis pipeline (`GEOADD`, `SET EX 60`, `ZADD`, `SMEMBERS`, `SET db_sync NX`) and skips Postgres entirely unless the 15s `db_sync` lock succeeds.
   - *Trade-off*: Postgres `riders.last_lat/last_lng` lags Redis by up to 15s (non-critical since dispatch and live ETA read Redis), while cutting Postgres write QPS from 5s pings by ~3x–10x.

5. **Dual Queue Bus (`vercel-queue` vs. Redis Streams)**
   - *Choice*: `app/services/queue_bus.py` publishes to `vercel.queue` when `VERCEL=1` (`dispatch_subscriber.py` push worker) and Redis Streams + ZSET locally (`local_worker.py`).
   - *Trade-off*: Maintains two transport adapters behind one `enqueue_dispatch` interface, giving true serverless push workers in production and zero-external-broker local execution/testing.

6. **Server-Authoritative Decimal Currency (`NUMERIC(10, 2)`) & Grounded AI Fallback**
   - *Choice*: Totals come strictly from database `menu_items`, payment webhooks verify `HMAC-SHA256` with `whsec_aiopen_r2_test` (`payment_events` table deduplication) while keeping `PLACED -> ACCEPTED` under restaurant control, and `POST /api/support/ask` pairs Gemini (`gemini-3.5-flash-lite`) tool calling with a deterministic DB/Redis fallback so support endpoints remain available without an API key.
