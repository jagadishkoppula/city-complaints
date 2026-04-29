# ─────────────────────────────────────────────────────────────────────────────
# app/workers/grouping_worker.py
#
# ARQ background worker for asynchronous complaint grouping.
#
# PHASE 2 SCAFFOLD
# ────────────────
# Phase 1 (current default) runs grouping synchronously inside the HTTP
# request/response cycle.  This is simple and works well for moderate load.
# Phase 2 (this file) moves grouping to a background queue so POST /complaints
# returns immediately after INSERT, and grouping happens separately.
#
# To switch to Phase 2:
#   1. In complaints.py: remove the run_grouping() call and instead enqueue
#      a job: await arq_redis.enqueue_job("group_complaint", complaint_id)
#   2. Start the worker: `arq app.workers.grouping_worker.WorkerSettings`
#
# ARQ OVERVIEW
# ────────────
# ARQ is an async job queue that uses Redis as its broker.  Each job is a
# Python async function decorated implicitly by being listed in WorkerSettings.
# Job functions receive a `ctx` dict injected by ARQ that holds shared
# resources (pool, redis, settings) created in startup().
#
# WORKER LIFECYCLE
# ────────────────
# 1. startup(ctx)         — called once when the worker process starts
# 2. group_complaint(ctx) — called once per job; many may run concurrently
# 3. shutdown(ctx)        — called once when the worker process stops
# ─────────────────────────────────────────────────────────────────────────────

import time
from urllib.parse import urlparse
from uuid import UUID

import structlog
from arq.connections import RedisSettings

from app.config import get_settings
from app.database import close_pool, create_pool, get_connection
from app.services.embedding import encode_text, format_vector, load_model
from app.services.grouping import run_grouping
from app.services.redis_cache import get_redis
from app.services.webhook import dispatch_grouping_webhook

logger = structlog.get_logger()

# Fetch the complaint data needed for grouping.
# Note: this query runs WITHOUT RLS active (no set_config call yet).
# The worker fetches raw data first, then opens an RLS-scoped connection for
# the actual grouping operations.  We only process complaints in status='open'
# to skip already-grouped or resolved ones.
_FETCH_COMPLAINT_SQL = """
SELECT
    id, city_id, department_id, category, description,
    ST_Y(location) AS lat, ST_X(location) AS lng, h3_cell
FROM complaints
WHERE id = $1 AND status = 'open'
"""


async def startup(ctx: dict) -> None:
    # ARQ calls startup() once before the worker begins processing jobs.
    # We use ctx as a shared state bag — anything stored here is available
    # in every job function via the same ctx dict reference.
    settings = get_settings()
    ctx["settings"] = settings
    logger.info(
        "worker_startup_begin",
        db_pool_min=settings.db_pool_min_size,
        db_pool_max=settings.db_pool_max_size,
        redis_url=settings.redis_url,
        embedding_model=settings.embedding_model,
    )

    # Create a dedicated DB connection pool for the worker process.
    # This is separate from the FastAPI app's pool so the two don't compete
    # for connections under load.
    t0 = time.perf_counter()
    ctx["pool"] = await create_pool(settings)
    logger.info("worker_db_pool_ready", elapsed_ms=round((time.perf_counter() - t0) * 1000))

    # Connect to Redis for the Layer 1 cache lookups inside run_grouping.
    t0 = time.perf_counter()
    ctx["redis"] = await get_redis(settings.redis_url)
    logger.info("worker_redis_ready", elapsed_ms=round((time.perf_counter() - t0) * 1000))

    # Load the embedding model into RAM (same model as the web process).
    # Each worker process has its own copy — no cross-process sharing needed.
    load_model(settings.embedding_model)
    logger.info("worker_startup_complete")


async def shutdown(ctx: dict) -> None:
    # Called when ARQ receives SIGTERM or the process exits cleanly.
    # Release DB connections and close the Redis socket gracefully.
    logger.info("worker_shutdown_begin")
    await close_pool(ctx["pool"])
    await ctx["redis"].aclose()
    logger.info("worker_shutdown_complete")


async def group_complaint(ctx: dict, complaint_id: str) -> dict:
    # This is the ARQ job function.  ARQ calls it with ctx (shared resources)
    # and any arguments that were passed to enqueue_job().
    settings = ctx["settings"]
    pool = ctx["pool"]
    r = ctx["redis"]

    t_total = time.perf_counter()
    logger.info("worker_job_start", complaint_id=complaint_id)

    # ── Step 1: Fetch complaint data (no RLS) ─────────────────────────────────
    # We borrow a raw connection (not via get_connection) to fetch the complaint
    # row.  RLS is not set here because we don't know the tenant yet — we need
    # to read city_id from the row first.  The worker is a trusted internal
    # process (not user-facing), so bypassing RLS for this read is intentional.
    async with pool.acquire() as raw_conn:
        row = await raw_conn.fetchrow(_FETCH_COMPLAINT_SQL, UUID(complaint_id))

    if not row:
        # Complaint was deleted, already grouped by Phase 1, or doesn't exist.
        logger.info("worker_complaint_skipped", complaint_id=complaint_id, reason="not_found_or_not_open")
        return {"skipped": True}

    tenant_id = str(row["city_id"])
    category = row["category"]
    description = row["description"]
    lat = float(row["lat"])
    lng = float(row["lng"])
    h3_cell = int(row["h3_cell"])

    logger.debug(
        "worker_complaint_loaded",
        complaint_id=complaint_id,
        tenant_id=tenant_id,
        category=category,
        lat=lat,
        lng=lng,
        h3_cell=h3_cell,
        description_chars=len(description),
    )

    # ── Step 2: Encode text → embedding ───────────────────────────────────────
    # encode_text offloads SentenceTransformer inference to a thread so it
    # doesn't block the ARQ event loop (which could delay other pending jobs).
    t0 = time.perf_counter()
    embedding = await encode_text(description)
    embedding_str = format_vector(embedding)
    logger.debug("worker_embedding_done", complaint_id=complaint_id, embed_ms=round((time.perf_counter() - t0) * 1000))

    # ── Step 3: Run grouping pipeline under RLS ───────────────────────────────
    # Now that we know the tenant_id, open an RLS-scoped connection.
    # get_connection sets app.city_id and app.department_id session variables
    # so PostgreSQL's RLS policies apply correctly during run_grouping.
    webhook_url = None
    async with get_connection(pool, tenant_id, tenant_id) as conn:
        result = await run_grouping(
            conn=conn,
            r=r,
            complaint_id=complaint_id,
            tenant_id=tenant_id,
            category=category,
            embedding_str=embedding_str,
            lat=lat,
            lng=lng,
            h3_cell=h3_cell,
            settings=settings,
        )
        # Fetch the webhook URL inside the same RLS-scoped connection while
        # it's open, then dispatch outside so we don't hold the connection
        # longer than needed.
        row_w = await conn.fetchrow("SELECT webhook_url FROM tenants WHERE id = $1", UUID(tenant_id))
        webhook_url = row_w["webhook_url"] if row_w else None

    # ── Step 4: Dispatch webhook (if configured) ───────────────────────────────
    # In the worker we await the webhook call directly (no create_task) because
    # the job result is not user-facing — a small extra wait is acceptable and
    # simpler than managing background tasks inside a background worker.
    if webhook_url:
        logger.debug("worker_webhook_dispatch", complaint_id=complaint_id, url=webhook_url)
        await dispatch_grouping_webhook(
            webhook_url=webhook_url,
            complaint_id=complaint_id,
            grouping_result=result,
            timeout_seconds=settings.webhook_timeout_seconds,
        )

    total_ms = round((time.perf_counter() - t_total) * 1000)
    logger.info(
        "worker_job_done",
        complaint_id=complaint_id,
        outcome=result.get("status"),
        group_id=result.get("group_id"),
        similarity=result.get("similarity_score"),
        total_ms=total_ms,
    )
    return result


def _redis_settings_from_url(url: str) -> RedisSettings:
    # arq's RedisSettings has no from_dsn() classmethod (unlike redis-py).
    # We parse the URL manually and map components to keyword arguments.
    # Example URL: "redis://:password@localhost:6379/0"
    parsed = urlparse(url)
    return RedisSettings(
        host=parsed.hostname or "localhost",
        port=parsed.port or 6379,
        password=parsed.password,           # None if not in URL
        database=int(parsed.path.lstrip("/")) if parsed.path and parsed.path != "/" else 0,
    )


class WorkerSettings:
    # ARQ reads this class (by convention) to configure the worker process.
    # It does NOT need to be instantiated — ARQ inspects the class attributes directly.

    # functions: list of async functions that ARQ will register as job handlers.
    # Job names are the function names (e.g. "group_complaint").
    functions = [group_complaint]

    # Lifecycle hooks called once per worker process.
    on_startup = startup
    on_shutdown = shutdown

    # Redis connection settings for the job queue broker.
    # Evaluated at import time so the module must be importable without a running server.
    redis_settings = _redis_settings_from_url(get_settings().redis_url)

    # max_jobs: maximum concurrent job coroutines per worker process.
    # Set low because each job runs the embedding model (CPU-bound thread).
    max_jobs = 10

    # job_timeout: seconds before ARQ considers the job stuck and marks it failed.
    job_timeout = 60
