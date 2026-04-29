# ─────────────────────────────────────────────────────────────────────────────
# app/main.py
#
# FastAPI application entry point.
#
# Responsibilities:
#   1. Configure structured JSON logging (structlog).
#   2. Run startup / shutdown logic via the lifespan context manager:
#        - load the sentence-transformer embedding model into RAM
#        - create the asyncpg database connection pool
#        - connect to Redis
#   3. Wire up Prometheus metrics, HTTP middleware, and all routers.
#   4. Provide GET /health and a catch-all exception handler.
# ─────────────────────────────────────────────────────────────────────────────

import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncGenerator

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator

from app.config import get_settings
from app.database import close_pool, create_pool
from app.routers import complaints, groups, tenants
from app.services.embedding import load_model
from app.services.redis_cache import get_redis

logger = structlog.get_logger()


def _configure_logging() -> None:
    # structlog is a structured logging library that outputs JSON lines.
    # Each log record is a flat JSON object — easy to ingest into Datadog,
    # Loki, CloudWatch, etc.
    #
    # Processor pipeline (applied left-to-right to every log event):
    #   merge_contextvars  — copies thread-local context vars (e.g. request_id
    #                        bound in the HTTP middleware) into the log record.
    #   add_log_level      — adds "level": "info" / "warning" / etc.
    #   TimeStamper        — adds "timestamp": "2024-01-01T00:00:00Z".
    #   JSONRenderer       — serialises the whole dict to a JSON string for stdout.
    #
    # wrapper_class=make_filtering_bound_logger(logging.INFO) means DEBUG logs
    # are silently dropped in production.  Change to logging.DEBUG to see them.
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    # FastAPI's lifespan replaces the old @app.on_event("startup") pattern.
    # Everything before `yield` runs at startup; everything after runs at
    # shutdown.  Shared resources (pool, redis) are stored on app.state so
    # route handlers can reach them via `request.app.state`.
    settings = get_settings()
    _configure_logging()

    logger.info("startup_begin", embedding_model=settings.embedding_model)

    # Load the sentence-transformer model into RAM.  This is a synchronous,
    # CPU-bound operation (~3-5 s on first run, includes model download).
    # It blocks the event loop here, but startup is a one-time cost and
    # there are no concurrent requests yet.
    t0 = time.perf_counter()
    load_model(settings.embedding_model)
    logger.info("startup_embedding_ready", elapsed_ms=round((time.perf_counter() - t0) * 1000))

    # Create the asyncpg connection pool.  min_size connections are opened
    # eagerly so the first real requests don't pay connection setup latency.
    logger.info(
        "startup_creating_db_pool",
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
    )
    t0 = time.perf_counter()
    app.state.pool = await create_pool(settings)
    logger.info("startup_db_pool_ready", elapsed_ms=round((time.perf_counter() - t0) * 1000))

    # Connect to Redis.  redis.asyncio.Redis is lazy by default, so we ping
    # it here to confirm the connection is actually working before accepting traffic.
    logger.info("startup_connecting_redis", url=settings.redis_url)
    t0 = time.perf_counter()
    app.state.redis = await get_redis(settings.redis_url)
    logger.info("startup_redis_ready", elapsed_ms=round((time.perf_counter() - t0) * 1000))

    logger.info("startup_complete")
    yield  # ← application runs here; everything below runs on shutdown

    # Graceful shutdown: drain in-flight DB queries and close Redis socket.
    logger.info("shutdown_begin")
    await close_pool(app.state.pool)
    await app.state.redis.aclose()
    logger.info("shutdown_complete")


app = FastAPI(
    title="City Complaint Management System",
    version="1.0.0",
    description="Multi-tenant civic complaint platform with smart deduplication",
    lifespan=lifespan,
)

# Prometheus metrics: automatically tracks request count, latency histograms,
# and in-progress requests for every route.  Exposed at GET /metrics in the
# Prometheus text format so Prometheus can scrape it.
Instrumentator().instrument(app).expose(app)

# Register all API routers (each file in app/routers/ owns a prefix).
app.include_router(tenants.router)    # /tenants, /auth/token
app.include_router(complaints.router) # /complaints
app.include_router(groups.router)     # /complaint-groups


@app.middleware("http")
async def request_logging_middleware(request: Request, call_next):
    # Assign a unique ID to every request so all log lines from the same
    # request can be correlated in log aggregation tools.
    request_id = str(uuid.uuid4())

    # structlog contextvars are thread-/coroutine-local.  Binding request_id
    # here means every logger.info/debug call made anywhere during this request
    # (including inside services and routers) will automatically include
    # "request_id": "<uuid>" in its JSON output — no need to pass it as an arg.
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(request_id=request_id)

    t0 = time.perf_counter()
    logger.info(
        "request_start",
        method=request.method,
        path=request.url.path,
        query=str(request.url.query) or None,
        client=request.client.host if request.client else None,
    )

    response = await call_next(request)  # ← execute the actual route handler

    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    # Log 4xx/5xx at WARNING level so monitoring alerts can trigger on them.
    level = "warning" if response.status_code >= 400 else "info"
    getattr(logger, level)(
        "request_done",
        method=request.method,
        path=request.url.path,
        status_code=response.status_code,
        duration_ms=elapsed_ms,
    )
    # Echo the request ID back to the client so they can include it in bug reports.
    response.headers["X-Request-ID"] = request_id
    return response


@app.get("/health", tags=["ops"])
async def health() -> dict:
    # Lightweight liveness probe — no DB/Redis ping, so it always responds
    # even if those dependencies are temporarily unreachable.
    # Use readiness checks (separate endpoint or external probe) to gate traffic.
    return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()}


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    # Catch any unhandled exception that escapes a route handler.
    # Without this, FastAPI would return a default 500 with minimal detail.
    # Here we log the full exception type and message so it appears in our
    # structured logs, then return a safe generic message to the client
    # (never expose internal stack traces to API consumers).
    logger.error(
        "unhandled_exception",
        path=str(request.url.path),
        method=request.method,
        error=str(exc),
        exc_type=type(exc).__name__,
    )
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})
