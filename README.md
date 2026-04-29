# City Complaint Management System

A multi-tenant civic platform where residents submit complaints (potholes, road damage, water leaks, etc.) to city departments. The system automatically deduplicates near-identical complaints using a three-layer pipeline — Redis geo-cache, PostGIS spatial filter, and pgvector semantic similarity — grouping them within a 30-day rolling window, all completing in under 5 seconds.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Tech Stack](#tech-stack)
3. [Project Structure](#project-structure)
4. [Database Schema](#database-schema)
5. [Grouping Algorithm](#grouping-algorithm)
6. [API Reference](#api-reference)
7. [How to Launch](#how-to-launch)
8. [Configuration Reference](#configuration-reference)
9. [Observability](#observability)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│  Client (browser / mobile app / curl)                       │
└───────────────────────┬─────────────────────────────────────┘
                        │ HTTPS (JWT Bearer token)
                        ▼
┌─────────────────────────────────────────────────────────────┐
│  FastAPI  (app/main.py)                                      │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────────────┐  │
│  │ /tenants     │  │ /complaints  │  │ /complaint-groups │  │
│  └──────────────┘  └──────┬───────┘  └───────────────────┘  │
│                           │                                  │
│  Middleware: JWT → RLS session vars (SET LOCAL in txn)       │
└───────────────────────────┼──────────────────────────────────┘
                            │
          ┌─────────────────▼─────────────────┐
          │  3-Layer Grouping Pipeline          │
          │  (app/services/grouping.py)         │
          │                                     │
          │  Layer 1: Redis SMEMBERS (H3 key)   │──► Redis 7
          │  Layer 2: PostGIS ST_DWithin         │──► PostgreSQL 16
          │  Layer 3: pgvector cosine similarity │──► PostgreSQL 16
          └────────────────────────────────────-┘
                            │
          ┌─────────────────▼─────────────────┐
          │  PostgreSQL 16                      │
          │  Extensions: PostGIS + pgvector     │
          │  Row-Level Security (RLS)           │
          └────────────────────────────────────-┘

  Phase 2 (scaffolded):
  POST /complaints → enqueue to Redis → ARQ worker → run_grouping → webhook
```

**Multi-tenancy**: One database, one schema. Every table carries `city_id` + `department_id` columns that both hold the same tenant UUID. PostgreSQL Row-Level Security (RLS) policies transparently filter all queries to the authenticated tenant — no application-layer `WHERE city_id = ?` clauses needed.

**Grouping SLA**: Phase 1 runs the full three-layer pipeline synchronously in the POST /complaints request (< 300 ms target). Phase 2 (worker scaffolded in `app/workers/`) moves this to an ARQ async queue and returns HTTP 202 immediately.

---

## Tech Stack

| Layer | Technology | Reason |
|---|---|---|
| API framework | **FastAPI** | Native asyncio, Pydantic v2 validation, automatic OpenAPI docs |
| Database | **PostgreSQL 16** | RLS for tenant isolation, PostGIS for geo, pgvector for embeddings — one system |
| Spatial queries | **PostGIS** | `ST_DWithin(...::geography, ..., metres)` radius search; GiST index |
| Geo pre-bucketing | **H3** (Uber, resolution 10) | Hex cells ~93 m wide; used as Redis cache key to skip the DB on cache hits |
| Vector similarity | **pgvector HNSW** | Dynamic inserts without index rebuild; 10–20 ms ANN search at scale |
| Embeddings | **sentence-transformers `all-MiniLM-L6-v2`** | 384-dim, ~15 ms CPU inference, 80 MB, no external API required |
| Async task queue | **ARQ** (Phase 2) | Pure asyncio, same event loop as FastAPI; zero JVM/Celery overhead |
| Cache / queue bus | **Redis 7** | H3 → complaint-ID sets (SMEMBERS < 5 ms); ARQ job queue |
| Connection pool | **asyncpg** pool | Native async Postgres driver; pool avoids per-request handshake cost |
| Auth | **JWT** (python-jose) | Stateless tenant context; `city_id` + `department_id` claims feed RLS |
| Structured logging | **structlog** | JSON output; every log line carries `request_id` and key context fields |
| Metrics | **Prometheus + Grafana** | `/metrics` endpoint auto-instrumented; P95 latency, per-tenant ingest rate |
| Containerisation | **Docker Compose** | Postgres + PostGIS + pgvector, Redis, API, worker — one command to start |

---

## Project Structure

```
city-complaints/
├── .env                        # Local secrets (copy from .env.example)
├── .env.example                # All config variables with documentation
├── Dockerfile                  # Python 3.11-slim image; installs deps, starts uvicorn
├── docker-compose.yml          # Spins up postgres, redis, api, worker
├── requirements.txt            # Pinned Python dependencies
├── migrations/
│   └── 001_initial.sql         # Complete DB schema (run once on first start)
└── app/
    ├── main.py                 # FastAPI application — lifespan, middleware, routers
    ├── config.py               # Settings loaded from .env via pydantic-settings
    ├── database.py             # asyncpg pool creation and RLS-scoped connection helper
    ├── dependencies.py         # FastAPI dependencies: JWT auth, RLS DB connection, admin check
    ├── middleware/             # (reserved for future ASGI middleware)
    ├── routers/
    │   ├── complaints.py       # POST /complaints, GET /complaints/{id}
    │   ├── groups.py           # GET/PATCH /complaint-groups[/{id}]
    │   └── tenants.py          # POST /tenants (admin), POST /auth/token
    ├── schemas/
    │   ├── complaint.py        # ComplaintCreate, ComplaintResponse, complaint_row_to_response()
    │   ├── group.py            # GroupResponse, GroupStatusUpdate
    │   └── tenant.py           # TenantCreate, TenantResponse
    ├── services/
    │   ├── embedding.py        # Singleton SentenceTransformer; async encode_text()
    │   ├── grouping.py         # 3-layer deduplication algorithm (the core of the system)
    │   ├── redis_cache.py      # H3-keyed Redis sets: lookup + add with TTL
    │   └── webhook.py          # Async HTTP POST for grouping notifications + URL lookup
    └── workers/
        └── grouping_worker.py  # ARQ WorkerSettings + group_complaint() job (Phase 2)
```

### File-by-file summary

#### `app/main.py`
Entry point. Defines the FastAPI `lifespan` context manager that:
1. Configures structlog JSON logging
2. Loads the SentenceTransformer model into memory (once, ~3–5 s on first cold start including model download)
3. Creates the asyncpg connection pool
4. Connects to Redis

Also registers an HTTP middleware that stamps every request with a `request_id` (bound to structlog context vars so all logs within the request carry it), logs the incoming method/path, and logs the response status + duration in milliseconds.

#### `app/config.py`
`Settings` dataclass backed by pydantic-settings. Reads `.env` once via `@lru_cache get_settings()`. All tunable parameters (grouping thresholds, H3 resolution, pool sizes, JWT TTL) live here.

#### `app/database.py`
Two functions: `create_pool` / `close_pool` for lifecycle management.
`get_connection(pool, city_id, dept_id)` is an `@asynccontextmanager` that:
1. Acquires a connection from the pool
2. Opens a transaction (`BEGIN`)
3. Calls `set_config('app.city_id', city_id, true)` and `set_config('app.department_id', dept_id, true)` — these are PostgreSQL session variables scoped to the current transaction
4. Yields the connection — RLS policies on all tables now automatically filter to this tenant
5. Commits on clean exit, rolls back on exception

#### `app/dependencies.py`
Three FastAPI dependencies:
- `get_current_tenant` — decodes the JWT Bearer token, extracts `city_id` / `department_id` / `sub`; raises HTTP 401 on any failure
- `get_db` — acquires an RLS-scoped connection via `get_connection()`; yields to the route handler; releases on exit
- `verify_admin` — checks `X-Admin-Secret` header via constant-time comparison; raises HTTP 403 on mismatch

#### `app/routers/tenants.py`
- `POST /tenants` — admin-gated (requires `X-Admin-Secret`). Inserts a city+department row into `tenants`. Returns 409 on duplicate.
- `POST /auth/token` — dev/demo helper. Looks up a tenant by city+department name, issues a JWT with `city_id` = `department_id` = tenant's UUID.

#### `app/routers/complaints.py`
`POST /complaints` orchestrates the full Phase 1 pipeline:
1. Calls `encode_text()` to generate the 384-dim embedding (~15 ms, runs on thread executor)
2. Computes the H3 cell ID for the complaint's lat/lng
3. INSERTs the complaint row with `status='open'`
4. Calls `run_grouping()` which mutates the row's `status` and `group_id` in the same transaction
5. Re-SELECTs the complaint to get the final state
6. Fires a webhook task if the tenant has a `webhook_url`

`GET /complaints/{id}` returns a single complaint. RLS makes the row invisible (404) if it belongs to a different tenant.

#### `app/routers/groups.py`
- `GET /complaint-groups` — paginated list of groups for the authenticated tenant. Optional `?status=` filter uses a single SQL query with a `($3::text IS NULL OR status = $3)` predicate — no `str.format()` SQL construction.
- `GET /complaint-groups/{id}` — group detail with all member complaints (JOIN on `complaint_group_members`).
- `PATCH /complaint-groups/{id}/status` — updates the group status and cascades it to all non-resolved member complaints.

#### `app/schemas/complaint.py`
Pydantic models for complaint request/response. `complaint_row_to_response(row)` is the canonical converter from asyncpg Record to `ComplaintResponse` — used by both the complaints and groups routers to avoid duplication.

#### `app/services/embedding.py`
Manages the `SentenceTransformer` singleton. `load_model()` is called once at startup. `encode_text(text)` runs inference on the asyncio thread-pool executor (`.run_in_executor(None, ...)`) so it never blocks the event loop.

#### `app/services/grouping.py`
The core business logic. `run_grouping()` orchestrates three layers:
1. `cache_lookup()` — Redis `SMEMBERS {tenant_id}:{category}:{h3_cell}` → set of UUIDs seen in the same hex cell
2. `_find_geo_candidates()` — PostGIS `ST_DWithin(...::geography, ..., radius_m)` within 30-day window; optionally narrows to Redis cache hits via a single parameterized query with an `IS NULL` filter guard
3. Cosine similarity is already embedded in the query's `ORDER BY embedding <=> $1::vector` — the best match is selected from the returned ranked list
4. Decision: similarity ≥ 0.80 → `grouped`; 0.70–0.80 → `pending_review`; < 0.70 or no geo match → `standalone` new group

All grouping writes (`complaint_group_members`, `UPDATE complaints`, `UPDATE complaint_groups.centroid`) happen within the caller's transaction.

#### `app/services/redis_cache.py`
`cache_lookup` and `cache_add` wrap Redis SMEMBERS/SADD+EXPIRE. All Redis failures are caught and logged — a Redis outage degrades gracefully to DB-only grouping without failing the request.

#### `app/services/webhook.py`
`dispatch_webhook()` is a fire-and-forget async POST via httpx. `dispatch_grouping_webhook()` is the canonical wrapper that owns the `complaint.grouped` event payload shape — called by both the complaints router and the ARQ worker. `get_tenant_webhook_url()` is the shared DB helper for fetching `webhook_url` from `tenants`.

#### `app/workers/grouping_worker.py`
Phase 2 scaffold. `WorkerSettings` is the ARQ entrypoint (`arq app.workers.grouping_worker.WorkerSettings`). `group_complaint(ctx, complaint_id)` performs the same three-layer grouping as the synchronous path but is called asynchronously from the Redis queue.

---

## Database Schema

### Tables

#### `tenants`
Registry of onboarded city+department pairs. Not row-secured — any authenticated request can see tenant metadata.

```sql
tenants (
    id            UUID  PRIMARY KEY DEFAULT gen_random_uuid(),
    city          VARCHAR(100) NOT NULL,      -- e.g. "New York City"
    department    VARCHAR(100) NOT NULL,      -- e.g. "Roads & Infrastructure"
    webhook_url   TEXT,                       -- optional POST endpoint for grouping events
    created_at    TIMESTAMPTZ DEFAULT now(),
    UNIQUE (city, department)
)
```

**Tenant identity**: A tenant is one `(city, department)` pair. Its `id` UUID is what the JWT carries in both the `city_id` and `department_id` claims, and what every complaint/group row stores in both its `city_id` and `department_id` columns. The redundancy is intentional — RLS policies compare both columns, making it future-safe if the data model ever separates city-level from department-level access.

#### `complaints`
Core table. One row per submitted citizen complaint.

```sql
complaints (
    id              UUID  PRIMARY KEY DEFAULT gen_random_uuid(),

    -- Tenant isolation (both hold the same tenant UUID — see above)
    city_id         UUID NOT NULL REFERENCES tenants(id),
    department_id   UUID NOT NULL REFERENCES tenants(id),

    category        VARCHAR(50) NOT NULL,    -- 'pothole' | 'water_leak' | 'road_damage' | …
    title           TEXT,
    description     TEXT NOT NULL,           -- source text for the embedding

    -- Spatial data
    location        GEOMETRY(Point, 4326),   -- WGS84 GPS point (PostGIS)
    h3_cell         BIGINT NOT NULL,         -- H3 res-10 hex cell ID (Redis cache key component)
    address         TEXT,                    -- human-readable, display only

    photo_urls      TEXT[],
    submitter_email TEXT,

    -- Grouping state
    group_id        UUID REFERENCES complaint_groups(id),
    status          VARCHAR(20) DEFAULT 'open',
                    -- open | grouped | pending_review | standalone | resolved

    embedding       VECTOR(384),             -- all-MiniLM-L6-v2 output
    created_at      TIMESTAMPTZ DEFAULT now(),
    updated_at      TIMESTAMPTZ DEFAULT now()  -- auto-updated by trigger
)
```

#### `complaint_groups`
One group per real-world issue. Created when the first complaint arrives; updated as duplicates merge in.

```sql
complaint_groups (
    id                UUID PRIMARY KEY,
    city_id           UUID NOT NULL REFERENCES tenants(id),
    department_id     UUID NOT NULL REFERENCES tenants(id),
    category          VARCHAR(50) NOT NULL,
    representative_id UUID REFERENCES complaints(id),  -- canonical / first complaint
    complaint_count   INT DEFAULT 1,
    centroid          GEOMETRY(Point, 4326),            -- geographic centre, updated on each merge
    status            VARCHAR(20) DEFAULT 'open',       -- open | in_progress | resolved
    first_reported_at TIMESTAMPTZ,
    last_reported_at  TIMESTAMPTZ
)
```

#### `complaint_group_members`
Junction table: which complaints belong to which group, plus the similarity score for audit/review.

```sql
complaint_group_members (
    complaint_id     UUID REFERENCES complaints(id),
    group_id         UUID REFERENCES complaint_groups(id),
    similarity_score FLOAT NOT NULL,   -- 0.70–1.0; < 0.80 = pending review
    added_at         TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (complaint_id, group_id)
)
```

### Row-Level Security (RLS)

RLS is enabled on `complaints`, `complaint_groups`, and `complaint_group_members`. The `appuser` role (used by the application) cannot bypass it.

**How it works at request time:**

```
1. JWT decoded in get_current_tenant()       → city_id = "uuid-xyz"
2. get_connection() calls:
     SELECT set_config('app.city_id', 'uuid-xyz', true),
            set_config('app.department_id', 'uuid-xyz', true)
   These session variables are scoped to the current transaction.
3. Every subsequent query on complaints or groups automatically has:
     WHERE city_id = current_setting('app.city_id')
       AND department_id = current_setting('app.department_id')
   appended by the RLS policy — no application-level WHERE clauses needed.
4. A complaint belonging to tenant B is invisible to tenant A: SELECT returns
   zero rows, not a 403. This prevents information leakage about other tenants.
```

### Indexes

| Index | Type | Covers |
|---|---|---|
| `idx_complaints_tenant_created` | B-tree composite | `(city_id, department_id, created_at DESC)` — recent complaints per tenant |
| `idx_complaints_geo` | GiST | `location` — PostGIS `ST_DWithin` spatial queries |
| `idx_complaints_h3_cell` | B-tree composite | `(city_id, department_id, category, h3_cell)` — H3 cache miss fallback |
| `idx_complaints_embedding` | HNSW | `embedding vector_cosine_ops` (m=16, ef=64) — ANN similarity search |
| `idx_complaints_open_status` | B-tree partial | `status = 'open'` — worker queue polling |
| `idx_groups_tenant_category` | B-tree composite | `(city_id, department_id, category, status)` — group lookups |

---

## Grouping Algorithm

```
New complaint submitted
         │
         ▼
Layer 1 — Redis H3 cache (< 5 ms)
  SMEMBERS {tenant_id}:{category}:{h3_cell_int}
  → set of complaint UUIDs seen in the same ~93 m hex cell
  → empty set on cache miss (falls through to Layer 2 with no filter)
         │
         ▼
Layer 2 + 3 — Single PostgreSQL query (< 50 ms)
  SELECT id, group_id, status,
         1 - (embedding <=> $embedding::vector) AS similarity
  FROM complaints
  WHERE category = $category
    AND created_at > NOW() - ($days * INTERVAL '1 day')
    AND ST_DWithin(location::geography, ST_MakePoint($lng,$lat)::geography, $radius)
    AND status != 'resolved'
    AND ($cache_ids::uuid[] IS NULL OR id = ANY($cache_ids::uuid[]))
  ORDER BY embedding <=> $embedding::vector
  LIMIT 20

  ← Returns rows ranked by cosine distance; RLS silently filters to tenant
         │
         ▼
Decision (best match = highest similarity score)
  similarity ≥ 0.80 AND existing group_id  → status = 'grouped'
  0.70 ≤ similarity < 0.80 AND group_id    → status = 'pending_review'
  no match / similarity < 0.70             → new group, status = 'standalone'
         │
         ▼
  Writes (within the same transaction as the INSERT):
  • INSERT complaint_group_members (complaint_id, group_id, similarity_score)
  • UPDATE complaints SET group_id=…, status=…
  • UPDATE complaint_groups SET complaint_count+1, centroid=ST_Centroid(…)
  • SADD {cache_key} {complaint_id}, EXPIRE {cache_key} {30d}
  • asyncio.create_task(dispatch_grouping_webhook(…))   ← fire and forget
```

---

## API Reference

All endpoints (except `/tenants` and `/auth/token`) require `Authorization: Bearer <jwt>`.

### Tenant Management

```
POST /tenants
  Header: X-Admin-Secret: <ADMIN_SECRET>
  Body:   { "city": "New York City", "department": "Roads & Infrastructure",
            "webhook_url": "https://dept.example.com/hook" }  ← optional
  → 201 TenantResponse | 409 if already exists

POST /auth/token?city=New+York+City&department=Roads+%26+Infrastructure
  → 200 { "access_token": "...", "token_type": "bearer" }
  → 404 if tenant not found
```

### Complaints

```
POST /complaints
  Body: {
    "category":    "pothole",
    "title":       "Large pothole on Main St",       ← optional
    "description": "Deep pothole near the intersection with 5th Ave, causing vehicle damage",
    "latitude":    40.7128,
    "longitude":   -74.0060,
    "address":     "Main St & 5th Ave, NYC",          ← optional
    "photo_urls":  ["https://cdn.example.com/a.jpg"], ← optional
    "submitter_email": "resident@example.com"         ← optional
  }
  → 201 ComplaintResponse (with status and group_id populated)

GET /complaints/{id}
  → 200 ComplaintResponse | 404
```

### Complaint Groups

```
GET /complaint-groups?page=1&limit=20&status=open
  → 200 [ GroupResponse, … ]   (no member details)

GET /complaint-groups/{id}
  → 200 GroupResponse (with members array populated)
  → 404

PATCH /complaint-groups/{id}/status
  Body: { "status": "in_progress" }   ← open | in_progress | resolved
  → 200 GroupResponse
  → 404
```

### Operational

```
GET /health   → 200 { "status": "ok", "timestamp": "…" }
GET /metrics  → Prometheus text format
```

---

## How to Launch

### Prerequisites

- [Docker Desktop](https://docs.docker.com/get-docker/) (or Docker Engine + Compose plugin)
- No local Python or PostgreSQL installation needed — everything runs in containers.

### Step 1 — Clone and configure

```bash
git clone <repo-url>
cd city-complaints

# Copy the example env file and review the values
cp .env.example .env
```

Key values to change before production use (defaults are fine for local dev):
```
JWT_SECRET=change-me-in-production-use-256-bit-random-string
ADMIN_SECRET=admin-secret-change-in-production
```

### Step 2 — Start the stack

```bash
docker compose up --build
```

What happens on first start:
1. PostgreSQL 16 + PostGIS + pgvector container starts; the migration script (`migrations/001_initial.sql`) runs automatically, creating all tables, RLS policies, and indexes.
2. Redis 7 container starts.
3. The `api` container builds the Python image and starts uvicorn.
4. On first boot the FastAPI process downloads the `all-MiniLM-L6-v2` model (~80 MB) from HuggingFace. **This takes 30–60 seconds on first run.** Subsequent starts use the Docker layer cache.
5. The `worker` container starts the ARQ worker (Phase 2 scaffold — idle until jobs are enqueued).

Wait until you see:
```
city_complaints_api  | {"event": "startup_complete", ...}
```

### Step 3 — Verify the stack is up

```bash
curl http://localhost:8000/health
# → {"status": "ok", "timestamp": "2026-04-29T..."}
```

### Step 4 — Create a tenant

```bash
curl -s -X POST http://localhost:8000/tenants \
  -H "X-Admin-Secret: admin-secret-change-in-production" \
  -H "Content-Type: application/json" \
  -d '{"city": "New York City", "department": "Roads & Infrastructure"}' | jq .
```

Save the `id` from the response — this is your `tenant_id`.

### Step 5 — Get an auth token

```bash
TOKEN=$(curl -s "http://localhost:8000/auth/token?city=New+York+City&department=Roads+%26+Infrastructure" \
  | jq -r .access_token)
echo $TOKEN
```

### Step 6 — Submit complaints

```bash
# First complaint — creates a new standalone group
curl -s -X POST http://localhost:8000/complaints \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "category": "pothole",
    "description": "Large pothole on Main Street near the intersection with 5th Avenue, causing vehicle damage",
    "latitude": 40.7128,
    "longitude": -74.0060
  }' | jq '{id, status, group_id}'

# Second complaint — should be auto-grouped (same location, similar text)
curl -s -X POST http://localhost:8000/complaints \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "category": "pothole",
    "description": "Big pothole at Main Street and 5th Avenue intersection, very dangerous",
    "latitude": 40.7129,
    "longitude": -74.0061
  }' | jq '{id, status, group_id}'
```

The second complaint should return `"status": "grouped"` with the same `group_id` as the first.

### Step 7 — View groups

```bash
curl -s http://localhost:8000/complaint-groups \
  -H "Authorization: Bearer $TOKEN" | jq '.[0] | {id, complaint_count, status}'
```

### Step 8 — Resolve a group

```bash
GROUP_ID="<paste group_id from above>"
curl -s -X PATCH "http://localhost:8000/complaint-groups/$GROUP_ID/status" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"status": "resolved"}' | jq .status
```

### Interactive API docs

FastAPI auto-generates Swagger UI at:
```
http://localhost:8000/docs
```

### Stop the stack

```bash
docker compose down          # stops containers, keeps volumes (data persists)
docker compose down -v       # stops containers AND deletes all data volumes
```

---

## Configuration Reference

All settings are read from `.env` (or environment variables). The defaults in `.env.example` are suitable for local development.

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql://appuser:apppassword@postgres:5432/citycomplaints` | asyncpg DSN. Use `postgres` (service name) inside Docker, `localhost` for local dev. |
| `REDIS_URL` | `redis://redis:6379` | Redis DSN. Same host naming note as above. |
| `JWT_SECRET` | *(must set)* | 256-bit random string. Used to sign and verify Bearer tokens. |
| `JWT_ALGORITHM` | `HS256` | JWT signing algorithm. |
| `JWT_EXPIRE_MINUTES` | `1440` | Token lifetime (24 hours). |
| `EMBEDDING_MODEL` | `all-MiniLM-L6-v2` | HuggingFace model name. Downloaded on first run. |
| `GEO_RADIUS_METERS` | `200.0` | Radius for PostGIS `ST_DWithin` proximity check. |
| `COSINE_THRESHOLD_AUTO` | `0.80` | Similarity ≥ this → auto-group. |
| `COSINE_THRESHOLD_REVIEW` | `0.70` | Similarity ≥ this but < AUTO → flag for staff review. |
| `H3_RESOLUTION` | `10` | H3 hex resolution (~93 m cells). 11 = ~41 m for denser cities. |
| `GROUPING_WINDOW_DAYS` | `30` | Only consider complaints created within this rolling window. |
| `ADMIN_SECRET` | *(must set)* | Value for `X-Admin-Secret` header on `POST /tenants`. |
| `WEBHOOK_TIMEOUT_SECONDS` | `5` | Max wait for tenant webhook endpoint to respond. |
| `DB_POOL_MIN_SIZE` | `2` | Minimum asyncpg pool connections kept alive. |
| `DB_POOL_MAX_SIZE` | `10` | Maximum asyncpg pool connections. |

---

## Observability

### Structured logs (structlog JSON)

Every log line is a JSON object. All lines within a single HTTP request share the same `request_id` field (set by the request middleware and bound to structlog's context vars). Key log events:

| Event | Level | Where | Key fields |
|---|---|---|---|
| `request_start` | INFO | middleware | `method`, `path`, `client` |
| `request_done` | INFO/WARN | middleware | `status_code`, `duration_ms` |
| `complaint_submit_start` | INFO | complaints router | `tenant_id`, `category`, `lat`, `lng` |
| `complaint_inserted` | INFO | complaints router | `complaint_id`, `insert_ms` |
| `grouping_start` | INFO | grouping service | `complaint_id`, `h3_cell`, thresholds |
| `grouping_layer1_cache` | DEBUG | grouping service | `cache_hit`, `candidates_from_cache` |
| `geo_candidates_fetched` | DEBUG | grouping service | `db_results`, `query_ms`, `used_cache_filter` |
| `grouping_layer3_similarities` | DEBUG | grouping service | `candidate_count`, `top_similarities` |
| `grouping_best_match` | DEBUG | grouping service | `best_similarity`, `has_existing_group` |
| `grouping_done` | INFO | grouping service | `outcome`, `group_id`, `similarity`, `total_ms` |
| `complaint_submit_done` | INFO | complaints router | `total_ms`, `embed_ms`, `insert_ms`, `group_ms` |
| `webhook_dispatching` | INFO | webhook service | `url`, `event` |
| `webhook_delivered` | INFO | webhook service | `status_code`, `elapsed_ms` |
| `redis_cache_hit` | DEBUG | redis cache | `key`, `candidate_count` |
| `redis_cache_miss` | DEBUG | redis cache | `key` |
| `auth_jwt_invalid` | WARN | dependencies | `error` |
| `admin_auth_failed` | WARN | dependencies | — |
| `unhandled_exception` | ERROR | main | `exc_type`, `error` |

### Prometheus metrics

The `/metrics` endpoint (auto-instrumented by `prometheus_fastapi_instrumentator`) exposes:
- `http_requests_total{method, handler, status}` — request counts by status
- `http_request_duration_seconds{method, handler}` — latency histograms

### Suggested Grafana panels

- P95 request latency for `POST /complaints`
- `grouping_done` total_ms histogram (breakdown by outcome: grouped / pending_review / standalone)
- Redis cache hit rate (`redis_cache_hit` vs `redis_cache_miss` counts)
- `complaint_inserted` rate per minute (ingest throughput)
