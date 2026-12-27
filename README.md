# Tomato Delivery Backend

Food delivery backend built with **FastAPI**, **PostgreSQL (Neon)**, **Redis (Upstash)**, **Vercel Queues**, and **Google Gemini** tool calling.

- **Live API**: https://tomato-zeta-seven.vercel.app
- **OpenAPI / Swagger UI**: https://tomato-zeta-seven.vercel.app/docs
- **Health Check**: https://tomato-zeta-seven.vercel.app/health
- **Architecture Details & Diagrams**: [ARCHITECTURE.md](ARCHITECTURE.md)

---

## Feature Status

| Requirement | Feature | Status | Implementation |
| :--- | :--- | :--- | :--- |
| **M1** | Auth & Roles (`customer`, `restaurant`, `rider`, `admin` JWT), Pydantic validation, uniform error JSON | Complete | `app/api/auth.py`, `app/core/security.py`, `app/core/errors.py` |
| **M2** | Order State Machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`), cancellation + 120s refund window, `Idempotency-Key` | Complete | `app/api/orders.py`, `app/services/orders.py` |
| **M3** | Rider Locations (5s pings in Redis GEO + native 60s expiry TTL + offline reaper + 15s throttled DB sync) | Complete | `app/api/riders.py`, `app/services/geo.py`, `app/workers/local_worker.py` |
| **M4** | Async Broadcast Dispatch (`30s` offer waves, `+20%` boost at 5 min unassigned, `FOR UPDATE` single-winner & capacity safety) | Complete | `app/services/dispatch.py`, `app/services/queue_bus.py`, `app/workers/dispatch_subscriber.py` |
| **M5** | Live SSE Tracking (`GET /api/orders/:id/track`) with dynamic leg-aware ETA over Redis Pub/Sub | Complete | `app/services/tracking.py`, `app/api/orders.py` |
| **M6** | Signed Payment Webhook (`X-Signature` HMAC-SHA256 with `whsec_aiopen_r2_test`), idempotent processing & payment-gated acceptance | Complete | `app/api/payments.py` |
| **M7** | AI Support (`POST /api/support/ask`) using Gemini (`gemini-3.5-flash-lite`) tool calls + deterministic fallback & ops delay classification (`GET /api/ops/delays`) | Complete | `app/services/ai_support.py`, `app/api/support.py` |
| **M8** | Dispatch Race Integration Tests (parallel accepts, capacity limits, 60s expiry, 5-min boost, webhook idempotency) | Complete | `tests/test_dispatch_races.py`, `claude_tests/dispatch-races.test.mjs` |
| **M9** | Scale Simulators (200 orders & 100 moving riders over HTTP) | Complete | `scripts/simulate.py`, `claude_tests/simulate.mjs` |
| **Extra** | 2-Order Route Batching (`2.5km` pickup / `3.5–4.5km` dropoff), Surge-Aware Offering/Radius, Redis Sliding-Window Rate Limiting | Complete | `app/services/dispatch.py`, `app/services/orders.py`, `app/core/rate_limit.py` |

---

## Required API Contract & Support Tools

| Area | Endpoints / Symbols |
| :--- | :--- |
| Orders & Tracking | `POST /api/orders` (`Idempotency-Key`), `GET /api/orders/:id`, `POST /api/orders/:id/status`, `GET /api/orders/:id/track` |
| Riders & Dispatch | `POST /api/riders/:id/location`, `GET /api/riders/:id/offers`, `POST /api/riders/:id/offers/:offerId/accept` |
| Auth & Menus | `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me`, `GET /api/restaurants`, `GET /api/restaurants/:id/menu` |
| Payments Webhook | `POST /api/payments/webhook` |
| Eval Test Hook | `POST /api/eval/actors` (enabled when `ENABLE_EVAL_HOOKS=true`) |
| AI Support & Ops | `POST /api/support/ask`, `GET /api/ops/delays` |
| OpenAPI Docs | `GET /docs`, `GET /openapi.json`, `GET /redoc` |
| Gemini Support Tools | `get_order_snapshot`, `get_order_timeline`, `get_dispatch_state`, `get_rider_live_location`, `classify_order_delay` |

### Live Tracking Channel (SSE)

- **Endpoint**: `GET /api/orders/:id/track` (`text/event-stream`)
- **Auth**: Pass either `Authorization: Bearer <jwt>` or `?token=<jwt>` (for browser `EventSource`). Accessible to the owning customer, owning restaurant, assigned rider, or `admin`.
- **Events**: `snapshot` (on connect), `update` (real-time status, boost, or rider GPS/ETA push), `terminal` (`DELIVERED` / `CANCELLED`), `reconnect`, and `: keepalive` (15s).
- **Payload Fields**: `order_id`, `status`, `payment_status`, `rider_id`, `rider_location` (`{lat, lng}` or `null`), `eta_seconds`, `eta_minutes`, `delivery_offering`, `boost_applied`, `updated_at`.

---

## Configuration & `.env.example`

Copy `.env.example` to `.env` for local runs. Never commit `.env` or `.env.local`.

| Variable | Purpose | Example / Default |
| :--- | :--- | :--- |
| `DATABASE_URL` | PostgreSQL connection URL (Neon / local Postgres) | `postgresql+asyncpg://postgres:postgres@localhost:5432/tomato` |
| `REDIS_URL` | Redis connection URL (Upstash `rediss://` / local Redis) | `redis://localhost:6379/0` |
| `JWT_SECRET` | HS256 signing key for actor tokens | `change-me-to-a-long-random-secret` |
| `WEBHOOK_SECRET` | Payment webhook HMAC-SHA256 verification key | `whsec_aiopen_r2_test` |
| `ENABLE_EVAL_HOOKS` | Enables unauthenticated `POST /api/eval/actors` provisioning | `true` |
| `QUEUE_BACKEND` | Queue transport (`auto`, `vercel`, or `redis`) | `auto` |
| `GEMINI_API_KEY` | Optional Google Gemini API key (empty uses `deterministic_fallback`) | `""` |
| `GEMINI_MODEL` | Gemini model ID for `POST /api/support/ask` | `gemini-3.5-flash-lite` |
| `RATE_LIMIT_ENABLED` | Toggles Redis sliding-window rate limiter middleware | `true` |

---

## Local Setup

```bash
uv sync
cp .env.example .env
# Populate DATABASE_URL, REDIS_URL, JWT_SECRET, and optional GEMINI_API_KEY in .env
docker compose up -d postgres redis   # optional if using hosted Neon + Upstash
uv run alembic upgrade head
uv run uvicorn app.main:app --reload --port 8000
```

Open Swagger UI at http://127.0.0.1:8000/docs (or live at https://tomato-zeta-seven.vercel.app/docs).

---

## Test Logins & Actor Provisioning

No hardcoded credentials are stored in the repository or seeded into migrations. Instead, generate instant role-scoped test tokens via either the eval provisioning hook or standard registration/login endpoints:

### Option A: Instant Eval Actors (Recommended for Testing)

```bash
curl -X POST https://tomato-zeta-seven.vercel.app/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
```

Returns JWT bearer tokens for every role (`riders[].token`, `restaurants[].token`, `customers[].token`) with restaurants seeded (`Margherita Pizza`, `Classic Veg Burger`, `Paneer Tikka Bowl`, `Paneer Roll`, `Cold Brew Coffee`) and riders online near `near`.

### Option B: Standard Register & Login (`/api/auth/register` & `/api/auth/login`)

Register or log in as any role (`customer`, `restaurant`, `rider`, `admin`):

```bash
# Register a test account (swap role for "restaurant", "rider", or "admin")
curl -X POST https://tomato-zeta-seven.vercel.app/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"tester-customer@example.com","password":"TestPassword123!","name":"Test Customer","role":"customer"}'

# Login later to obtain a JWT bearer token
curl -X POST https://tomato-zeta-seven.vercel.app/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"tester-customer@example.com","password":"TestPassword123!"}'
```

*(For `restaurant`, optionally pass `"location": {"lat": 12.9716, "lng": 77.5946}`. For `rider`, optionally pass `"rider_capacity": 2`.)*

---

## Running Tests & Simulators

```bash
# Lint & Python unit/integration test suite (requires Postgres + Redis)
uv run ruff check .
uv run pytest -v

# Python M9 simulator: 200 orders & 100 moving riders
uv run python scripts/simulate.py --base-url http://127.0.0.1:8000

# Node.js dispatch race & 200-order / 100-rider simulation suite
node --test claude_tests/dispatch-races.test.mjs
node claude_tests/simulate.mjs
```

---

## AI Usage Log

### Runtime AI Integration (`M7` Support Agent)
- **Model & SDK**: Google Gemini (`gemini-3.5-flash-lite`) via `google-genai` inside `app/services/ai_support.py`.
- **Grounding Rules**: System instructions forbid fabricated statuses, ETAs, or coordinates; the model invokes `get_order_snapshot`, `get_order_timeline`, `get_dispatch_state`, `get_rider_live_location`, and `classify_order_delay` against live Neon Postgres + Upstash Redis state (temperature `0.1`, max 5 turns), persists `OrderDelayLog` classifications (`GET /api/ops/delays`), and falls back cleanly to `deterministic_fallback` if `GEMINI_API_KEY` is missing or errors.

### Development AI Assistance Log

| Phase | AI Usage Scope | Verification & Outcome |
| :--- | :--- | :--- |
| Architecture & Planning | Designed modular FastAPI + Postgres/Redis + Vercel Queues architecture and state transitions | Reviewed requirements (`M1`–`M9`) and user decisions prior to implementation |
| Backend Implementation | Scaffolded ORM models, Alembic migrations (`0001`–`0003`), API routes, dispatch worker, SSE tracking, AI tools, and pytest suite | Verified with `ruff check .` (`0` issues) and `12/12` `pytest` integration tests |
| Performance & Race Tuning | Diagnosed 15s cloud RTT timeouts and wave bottlenecks under `claude_tests`; added composite index, `BlockingConnectionPool`, pre-lock checks, wave sizing, and pipelined Redis ops | Verified with `claude_tests/simulate.mjs` (`200/200` delivered, `0` violations, `0` timeouts) and `dispatch-races.test.mjs` (`5/5` active tests passed) |
| Deployment & Live QA | Prepared git hygiene, `ARCHITECTURE.md`/`README.md`, provisioned Vercel project/env vars, caught deprecated `gemini-2.5-flash` 404, upgraded to `gemini-3.5-flash-lite`, deployed to Vercel | Verified incognito `/health`, `/docs`, `Vercel Queues` race tests (`5/5`), and live `POST /api/support/ask` (`llm_provider: "gemini"`) |

---

## Vercel Deployment

1. Provision **Neon Postgres** (`DATABASE_URL`) and **Upstash Redis** (`REDIS_URL`).
2. Configure environment variables on Vercel (`DATABASE_URL`, `REDIS_URL`, `JWT_SECRET`, `WEBHOOK_SECRET=whsec_aiopen_r2_test`, `ENABLE_EVAL_HOOKS=true`, `QUEUE_BACKEND=auto`, `GEMINI_API_KEY`, `GEMINI_MODEL=gemini-3.5-flash-lite`, `RATE_LIMIT_ENABLED=true`).
3. Run Alembic migrations against `DATABASE_URL` (`uv run alembic upgrade head`).
4. Deploy with `vercel --prod` (or push to `main` via connected GitHub repo). `pyproject.toml` configures `app.main:app` and the private `app.workers.dispatch_subscriber` Vercel Queue consumer.
