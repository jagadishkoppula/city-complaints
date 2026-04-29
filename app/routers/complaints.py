# ─────────────────────────────────────────────────────────────────────────────
# app/routers/complaints.py
#
# Two endpoints for complaint submission and retrieval:
#
#   POST /complaints              — submit a new complaint, run grouping
#   GET  /complaints/{id}         — fetch a single complaint by UUID
#
# POST /complaints FLOW
# ─────────────────────
# 1. Validate request body (Pydantic ComplaintCreate).
# 2. Encode the description into a 384-dim embedding vector (thread executor).
# 3. Compute the H3 cell index from lat/lng.
# 4. INSERT the complaint row into PostgreSQL (status='open').
# 5. Run the 3-layer grouping pipeline (Redis → PostGIS → pgvector).
#    grouping updates the complaint's status and group_id in the same transaction.
# 6. Re-SELECT the complaint to get the final state written by grouping.
# 7. Optionally dispatch a fire-and-forget webhook to the tenant's endpoint.
# 8. Return the ComplaintResponse.
#
# All DB work (steps 4-6) runs inside a single transaction opened by get_db.
# If anything fails after the INSERT, the whole transaction rolls back and
# the complaint does not appear in the database.
# ─────────────────────────────────────────────────────────────────────────────

import asyncio
import time
from uuid import UUID

import asyncpg
import h3
import structlog
from fastapi import APIRouter, Depends, HTTPException, Request, status

from app.config import Settings, get_settings
from app.dependencies import get_current_tenant, get_db
from app.schemas.complaint import ComplaintCreate, ComplaintResponse, complaint_row_to_response
from app.services.embedding import encode_text, format_vector
from app.services.grouping import run_grouping
from app.services.webhook import dispatch_grouping_webhook, get_tenant_webhook_url

logger = structlog.get_logger()

router = APIRouter(prefix="/complaints", tags=["complaints"])

# ── SQL ───────────────────────────────────────────────────────────────────────
#
# INSERT: store location as a PostGIS POINT geometry in SRID 4326 (WGS84).
#   ST_MakePoint(longitude, latitude) — longitude first (X axis = east-west).
#   photo_urls is cast to text[] because asyncpg passes list[str] as ARRAY.
#   embedding is cast to vector because asyncpg passes str '[...]' not VECTOR.
#
# RETURNING: unpack the geometry back to float columns using ST_Y (latitude)
#   and ST_X (longitude) so we don't need a second SELECT.
_INSERT_SQL = """
INSERT INTO complaints (
    city_id, department_id, category, title, description,
    location, h3_cell, address, photo_urls,
    submitter_email, embedding, status
) VALUES (
    $1, $2, $3, $4, $5,
    ST_SetSRID(ST_MakePoint($6, $7), 4326),
    $8, $9, $10::text[], $11, $12::vector, 'open'
)
RETURNING
    id, city_id, department_id, category, title, description,
    ST_Y(location) AS latitude, ST_X(location) AS longitude,
    h3_cell, address, photo_urls, group_id, status,
    submitter_email, created_at, updated_at
"""

# SELECT: same column list as INSERT RETURNING so complaint_row_to_response
# handles both without branching.
_SELECT_SQL = """
SELECT
    id, city_id, department_id, category, title, description,
    ST_Y(location) AS latitude, ST_X(location) AS longitude,
    h3_cell, address, photo_urls, group_id, status,
    submitter_email, created_at, updated_at
FROM complaints
WHERE id = $1
"""


@router.post("", response_model=ComplaintResponse, status_code=201)
async def submit_complaint(
    body: ComplaintCreate,
    request: Request,
    tenant: dict = Depends(get_current_tenant),  # decoded JWT
    conn: asyncpg.Connection = Depends(get_db),  # RLS-scoped connection
    settings: Settings = Depends(get_settings),
) -> ComplaintResponse:
    tenant_id = tenant["city_id"]  # the single UUID for this city+department
    t_total = time.perf_counter()

    logger.info(
        "complaint_submit_start",
        tenant_id=tenant_id,
        category=body.category,
        lat=body.latitude,
        lng=body.longitude,
        has_title=body.title is not None,
        description_chars=len(body.description),
        photo_count=len(body.photo_urls),
    )

    # ── Step 1: Generate embedding ────────────────────────────────────────────
    # encode_text runs model.encode() on the thread-pool executor (~15 ms CPU)
    # so the event loop stays free for other requests during inference.
    t0 = time.perf_counter()
    embedding = await encode_text(body.description)
    embedding_str = format_vector(embedding)  # "[f1,f2,...,fn]" for pgvector
    embed_ms = round((time.perf_counter() - t0) * 1000)
    logger.debug("complaint_embedding_done", embed_ms=embed_ms, dims=len(embedding))

    # ── Step 2: Compute H3 cell ───────────────────────────────────────────────
    # H3 is a hierarchical hexagonal geospatial index by Uber.
    # Resolution 10 ≈ 93 m cells.  Complaints in the same cell share a Redis
    # cache key for Layer 1 of the grouping pipeline.
    # NOTE: h3.geo_to_h3 takes (latitude, longitude) — OPPOSITE of ST_MakePoint!
    h3_cell_str = h3.geo_to_h3(body.latitude, body.longitude, settings.h3_resolution)
    h3_cell_int = int(h3_cell_str, 16)  # store as integer in PostgreSQL BIGINT
    logger.debug(
        "complaint_h3_computed",
        h3_cell=h3_cell_str,
        resolution=settings.h3_resolution,
    )

    # ── Step 3: Persist the complaint (status='open') ─────────────────────────
    # Both city_id and department_id columns receive the same tenant UUID.
    # This is by schema design: RLS policies check both columns, and the JWT
    # carries both claims with the same value.
    t0 = time.perf_counter()
    row = await conn.fetchrow(
        _INSERT_SQL,
        tenant_id,          # $1  city_id
        tenant_id,          # $2  department_id (same UUID — schema design)
        body.category,      # $3
        body.title,         # $4  nullable
        body.description,   # $5
        body.longitude,     # $6  ST_MakePoint(lng, lat) — longitude first!
        body.latitude,      # $7
        h3_cell_int,        # $8
        body.address,       # $9  nullable
        body.photo_urls,    # $10  list[str] cast to text[]
        body.submitter_email,  # $11  nullable
        embedding_str,      # $12  '[...]' cast to vector
    )
    insert_ms = round((time.perf_counter() - t0) * 1000)
    complaint_id = str(row["id"])
    logger.info(
        "complaint_inserted",
        complaint_id=complaint_id,
        tenant_id=tenant_id,
        category=body.category,
        insert_ms=insert_ms,
    )

    # ── Step 4: Run grouping pipeline ─────────────────────────────────────────
    # run_grouping updates the complaint's status and group_id within the
    # SAME transaction, so the INSERT and all grouping writes are atomic.
    # If grouping raises, everything rolls back and the complaint is not stored.
    t0 = time.perf_counter()
    grouping_result = await run_grouping(
        conn=conn,
        r=request.app.state.redis,      # Redis client from app.state
        complaint_id=complaint_id,
        tenant_id=tenant_id,
        category=body.category,
        embedding_str=embedding_str,
        lat=body.latitude,
        lng=body.longitude,
        h3_cell=h3_cell_int,
        settings=settings,
    )
    group_ms = round((time.perf_counter() - t0) * 1000)
    logger.info(
        "complaint_grouping_result",
        complaint_id=complaint_id,
        outcome=grouping_result["status"],
        group_id=grouping_result["group_id"],
        similarity=grouping_result.get("similarity_score"),
        group_ms=group_ms,
    )

    # ── Step 5: Re-fetch the complaint ────────────────────────────────────────
    # The INSERT RETURNING captured status='open' before grouping ran.
    # We re-SELECT within the same transaction to get the final status/group_id
    # that run_grouping wrote.  Same transaction = sees own uncommitted writes.
    final_row = await conn.fetchrow(_SELECT_SQL, row["id"])
    result = complaint_row_to_response(final_row)

    total_ms = round((time.perf_counter() - t_total) * 1000)
    logger.info(
        "complaint_submit_done",
        complaint_id=complaint_id,
        status=result.status,
        group_id=str(result.group_id) if result.group_id else None,
        total_ms=total_ms,
        embed_ms=embed_ms,
        insert_ms=insert_ms,
        group_ms=group_ms,
    )

    # ── Step 6: Fire-and-forget webhook ───────────────────────────────────────
    # asyncio.create_task schedules the coroutine to run "in the background" —
    # it does NOT block the return of this handler.  The HTTP response is sent
    # to the client immediately; the webhook delivery happens concurrently.
    # If no webhook_url is configured for this tenant, skip silently.
    webhook_url = await get_tenant_webhook_url(conn, tenant_id)
    if webhook_url:
        logger.debug("complaint_webhook_enqueued", complaint_id=complaint_id, url=webhook_url)
        asyncio.create_task(
            dispatch_grouping_webhook(
                webhook_url=webhook_url,
                complaint_id=complaint_id,
                grouping_result=grouping_result,
                timeout_seconds=settings.webhook_timeout_seconds,
            )
        )
    else:
        logger.debug("complaint_no_webhook_configured", tenant_id=tenant_id)

    return result


@router.get("/{complaint_id}", response_model=ComplaintResponse)
async def get_complaint(
    complaint_id: UUID,
    conn: asyncpg.Connection = Depends(get_db),  # RLS scopes result to tenant
) -> ComplaintResponse:
    # Simple point-lookup.  RLS on the complaints table ensures a tenant can
    # only retrieve their own complaint — requesting another tenant's UUID
    # returns 404 (not 403) so we don't leak existence information.
    logger.debug("complaint_fetch", complaint_id=str(complaint_id))
    row = await conn.fetchrow(_SELECT_SQL, complaint_id)
    if not row:
        logger.info("complaint_not_found", complaint_id=str(complaint_id))
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Complaint not found")
    result = complaint_row_to_response(row)
    logger.debug("complaint_fetched", complaint_id=str(complaint_id), status=result.status)
    return result
