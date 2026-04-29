# ─────────────────────────────────────────────────────────────────────────────
# app/routers/groups.py
#
# Three endpoints for managing complaint groups (deduplicated clusters):
#
#   GET   /complaint-groups                  — paginated list with optional status filter
#   GET   /complaint-groups/{id}             — single group with all member complaints
#   PATCH /complaint-groups/{id}/status      — update group status (cascades to members)
#
# WHAT IS A COMPLAINT GROUP?
# ──────────────────────────
# When multiple citizens report the same issue (e.g. a pothole), the grouping
# pipeline merges them into a complaint_group row.  Staff can then work on the
# group as a unit rather than handling each complaint individually.
#
# GROUP STATUSES:
#   open         — newly created, not yet assigned
#   in_progress  — staff are working on it
#   resolved     — issue fixed; complaints within are also marked resolved
#
# STATUS CASCADE
# ──────────────
# When PATCH /status updates the group, a second UPDATE cascades the same
# status to all non-resolved member complaints.  This keeps the group and
# its members consistent without application-level loops.
# ─────────────────────────────────────────────────────────────────────────────

import time
from typing import Optional
from uuid import UUID

import asyncpg
import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, status

from app.dependencies import get_db
from app.schemas.complaint import ComplaintResponse, complaint_row_to_response
from app.schemas.group import GroupResponse, GroupStatusUpdate

logger = structlog.get_logger()

router = APIRouter(prefix="/complaint-groups", tags=["groups"])

# ── SQL templates ─────────────────────────────────────────────────────────────

# Optional-filter idiom: pass None for status_filter to return ALL groups.
# PostgreSQL evaluates ($3::text IS NULL) in constant time and skips the
# status = $3 check, effectively making the filter optional without building
# dynamic SQL strings.
# RLS on complaint_groups automatically restricts results to the current tenant.
_LIST_GROUPS_SQL = """
SELECT
    id, city_id, department_id, category, representative_id,
    complaint_count, status, first_reported_at, last_reported_at
FROM complaint_groups
WHERE ($3::text IS NULL OR status = $3)
ORDER BY last_reported_at DESC
LIMIT $1 OFFSET $2
"""

_GET_GROUP_SQL = """
SELECT
    id, city_id, department_id, category, representative_id,
    complaint_count, status, first_reported_at, last_reported_at
FROM complaint_groups
WHERE id = $1
"""

# JOIN to complaints to return full complaint details alongside the group.
# ST_Y/ST_X unpack the PostGIS POINT geometry back to float lat/lng.
# Ordered by added_at DESC so the most recently joined complaint appears first.
_GET_MEMBERS_SQL = """
SELECT
    c.id, c.city_id, c.department_id, c.category, c.title, c.description,
    ST_Y(c.location) AS latitude, ST_X(c.location) AS longitude,
    c.address, c.photo_urls, c.group_id, c.status,
    c.submitter_email, c.created_at, c.updated_at
FROM complaint_group_members cgm
JOIN complaints c ON c.id = cgm.complaint_id
WHERE cgm.group_id = $1
ORDER BY cgm.added_at DESC
"""

# RETURNING lets us respond with the updated group in one round-trip.
_UPDATE_GROUP_STATUS_SQL = """
UPDATE complaint_groups
SET status = $1
WHERE id = $2
RETURNING
    id, city_id, department_id, category, representative_id,
    complaint_count, status, first_reported_at, last_reported_at
"""

# Cascade the new status to member complaints, but skip already-resolved
# complaints — once resolved, individual complaints stay resolved even if
# the group is re-opened.
_CASCADE_COMPLAINT_STATUS_SQL = """
UPDATE complaints
SET status = $1, updated_at = NOW()
WHERE group_id = $2 AND status != 'resolved'
"""


def _build_group_response(row, members: Optional[list] = None) -> GroupResponse:
    # members is None for list responses (no nested data) and a list for the
    # detail endpoint.  GroupResponse.members is Optional[list[ComplaintResponse]].
    data = dict(row)
    data["members"] = members
    return GroupResponse(**data)


@router.get("", response_model=list[GroupResponse])
async def list_groups(
    conn: asyncpg.Connection = Depends(get_db),
    page: int = Query(1, ge=1),
    limit: int = Query(20, ge=1, le=100),
    status_filter: Optional[str] = Query(
        None,
        alias="status",
        # Validate the status query param before it hits the DB.
        pattern="^(open|in_progress|resolved)$",
    ),
) -> list[GroupResponse]:
    # Cursor-style pagination: page=1,limit=20 → OFFSET 0; page=2 → OFFSET 20.
    offset = (page - 1) * limit
    logger.info(
        "groups_list",
        page=page,
        limit=limit,
        offset=offset,
        status_filter=status_filter,
    )
    t0 = time.perf_counter()
    rows = await conn.fetch(_LIST_GROUPS_SQL, limit, offset, status_filter)
    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    logger.info(
        "groups_listed",
        count=len(rows),
        page=page,
        status_filter=status_filter,
        query_ms=elapsed_ms,
    )
    # members=None → list response does not include complaint details
    return [_build_group_response(row) for row in rows]


@router.get("/{group_id}", response_model=GroupResponse)
async def get_group(
    group_id: UUID,
    conn: asyncpg.Connection = Depends(get_db),
) -> GroupResponse:
    # Two sequential queries: one for the group row, one for its members.
    # We could do this with a single JOIN but separating them keeps the
    # GroupResponse construction straightforward.
    logger.debug("group_fetch", group_id=str(group_id))
    t0 = time.perf_counter()
    row = await conn.fetchrow(_GET_GROUP_SQL, group_id)
    if not row:
        # RLS hides rows from other tenants, so a cross-tenant UUID lookup
        # returns None here and we raise 404 — not 403 — to avoid confirming
        # that the group exists for a different tenant.
        logger.info("group_not_found", group_id=str(group_id))
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Group not found")

    member_rows = await conn.fetch(_GET_MEMBERS_SQL, group_id)
    members: list[ComplaintResponse] = [complaint_row_to_response(r) for r in member_rows]
    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    logger.info(
        "group_fetched",
        group_id=str(group_id),
        complaint_count=row["complaint_count"],
        member_rows_returned=len(members),
        query_ms=elapsed_ms,
    )
    return _build_group_response(row, members=members)


@router.patch("/{group_id}/status", response_model=GroupResponse)
async def update_group_status(
    group_id: UUID,
    body: GroupStatusUpdate,
    conn: asyncpg.Connection = Depends(get_db),
) -> GroupResponse:
    logger.info("group_status_update", group_id=str(group_id), new_status=body.status)
    t0 = time.perf_counter()

    # Update the group row and get the result in one query.
    # RETURNING None means the group_id doesn't exist (or belongs to another
    # tenant and was hidden by RLS) → 404.
    row = await conn.fetchrow(_UPDATE_GROUP_STATUS_SQL, body.status, group_id)
    if not row:
        logger.info("group_status_update_not_found", group_id=str(group_id))
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Group not found")

    # Cascade the status change to all non-resolved member complaints.
    # conn.execute returns the PostgreSQL command tag string, e.g. "UPDATE 3".
    # We split on whitespace and take the last token to get the affected count.
    result = await conn.execute(_CASCADE_COMPLAINT_STATUS_SQL, body.status, group_id)
    cascaded = int(result.split()[-1]) if result else 0
    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    logger.info(
        "group_status_updated",
        group_id=str(group_id),
        new_status=body.status,
        complaints_cascaded=cascaded,
        query_ms=elapsed_ms,
    )
    return _build_group_response(row)
