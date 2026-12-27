# Tomato Delivery Backend

Food delivery backend built with **FastAPI**, **PostgreSQL (Neon)**, **Redis (Upstash)**, **Vercel Queues**, and **Google Gemini** tool calling.

## Architecture

- **Order API (`app/api/orders.py`, `app/api/payments.py`)**: Role-based JWT auth (`customer`, `restaurant`, `rider`, `admin`), uniform JSON error envelope, server-side menu pricing (`NUMERIC(10, 2)`), idempotent order creation (`Idempotency-Key`), legal state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` + `CANCELLED` with a 120s full-refund customer window), and HMAC-SHA256 payment webhook verification (`X-Signature: t=<unix>,v1=<hex>`).
- **Location Ingestion (`app/api/riders.py`, `app/services/geo.py`)**: High-frequency 5s rider GPS pings written to Redis GEO (`GEOADD`/`GEOSEARCH`) with native `EX 60` liveness TTLs so riders silent for >60s go offline automatically.
- **Async Broadcast Dispatch (`app/services/dispatch.py`, `app/services/queue_bus.py`, `app/workers/`)**: Transitioning an order to `READY` enqueues an async dispatch job (never executed inside the HTTP request). Workers broadcast offers in waves (30s offer TTL, route-compatible 2-order batching, surge-aware radius/pricing, and a `+20%` offering boost after 5 minutes unassigned), while PostgreSQL `SELECT ... FOR UPDATE` locks ensure atomic single-winner assignment and strict capacity enforcement.
- **Live SSE Tracking (`GET /api/orders/:id/track`)**: Streams initial order state, live rider location pings, and dynamic leg-aware ETA updates via Redis Pub/Sub.
- **AI Support (`POST /api/support/ask`)**: Uses Gemini (`google-genai`, `gemini-3.5-flash-lite`) function calling over live Postgres/Redis tools (with a deterministic fallback when `GEMINI_API_KEY` is unset) and records ops delay classifications (`GET /api/ops/delays`).
- **OpenAPI Docs**: Interactive Swagger UI served at `/docs` (`/openapi.json`, `/redoc`).

## Key API Endpoints

| Area | Endpoints |
| :--- | :--- |
| Health & Docs | `GET /`, `GET /health`, `GET /docs` |
| Auth | `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me` |
| Restaurants | `GET /api/restaurants`, `GET /api/restaurants/:id/menu` |
| Orders & Tracking | `POST /api/orders` (`Idempotency-Key`), `GET /api/orders/:id`, `POST /api/orders/:id/status`, `GET /api/orders/:id/track` |
| Riders & Dispatch | `POST /api/riders/:id/location`, `GET /api/riders/:id/offers`, `POST /api/riders/:id/offers/:offerId/accept` |
| Payments Webhook | `POST /api/payments/webhook` |
| AI Support & Ops | `POST /api/support/ask`, `GET /api/ops/delays` |
| Eval Hooks (`ENABLE_EVAL_HOOKS=true`) | `POST /api/eval/actors` |

## Live Tracking Channel (SSE)

- **Endpoint**: `GET /api/orders/:id/track` (`text/event-stream`)
- **Auth**: Pass either `Authorization: Bearer <jwt>` or `?token=<jwt>` (for browser `EventSource`). Accessible to the owning customer, owning restaurant, assigned rider, or `admin`.
- **Events**:
  - `snapshot`: Initial order state, rider location (if assigned), and ETA upon connect.
  - `update`: Real-time push on status transitions, payment events, dispatch boosts, or rider 5s GPS pings.
  - `terminal`: Sent automatically when the order reaches `DELIVERED` or `CANCELLED`, closing the stream.
  - `reconnect` / `: keepalive`: Periodic stream heartbeat (15s) and graceful refresh before serverless connection limits (`sse_max_connection_seconds`).
- **Payload Fields**: `order_id`, `status`, `payment_status`, `rider_id`, `rider_location` (`{lat, lng}` or `null`), `eta_seconds`, `eta_minutes`, `delivery_offering`, `boost_applied`, `updated_at`.

## Local Setup

```bash
uv sync
cp .env.example .env
# Update DATABASE_URL, REDIS_URL, and optional GEMINI_API_KEY in .env
docker compose up -d postgres redis   # optional if using hosted Neon + Upstash
uv run alembic upgrade head
uv run uvicorn app.main:app --reload --port 8000
```

Open Swagger UI at `http://127.0.0.1:8000/docs`.

## Running Tests & Simulators

```bash
# Lint & Python unit/integration test suite (requires Postgres + Redis)
uv run ruff check .
uv run pytest -v

# Python M9 simulator: 200 orders & 100 moving riders
uv run python scripts/simulate.py --base-url http://127.0.0.1:8000

# Node.js dispatch race & full simulation suite (server running with ENABLE_EVAL_HOOKS=true)
node --test claude_tests/dispatch-races.test.mjs
node claude_tests/simulate.mjs
```

## Vercel Deployment

1. Provision **Neon Postgres** (`DATABASE_URL`) and **Upstash Redis** (`REDIS_URL`).
2. Configure environment variables on Vercel:
   - `DATABASE_URL`
   - `REDIS_URL`
   - `JWT_SECRET=<strong-secret>`
   - `WEBHOOK_SECRET=whsec_aiopen_r2_test`
   - `ENABLE_EVAL_HOOKS=true`
   - `QUEUE_BACKEND=auto`
   - `GEMINI_API_KEY=<optional>`
3. Run Alembic migrations against `DATABASE_URL` (`uv run alembic upgrade head`).
4. Deploy with `vercel --prod`. `pyproject.toml` configures `app.main:app` and the private `app.workers.dispatch_subscriber` Vercel Queue consumer.
