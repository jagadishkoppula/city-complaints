# ─────────────────────────────────────────────────────────────────────────────
# app/services/grouping.py
#
# The core duplicate-detection and grouping pipeline.
#
# THREE-LAYER ARCHITECTURE
# ────────────────────────
# Layer 1 — Redis H3 cache  (~0-5 ms)
#   SMEMBERS on key "{tenant}:{category}:{h3_cell}" returns UUIDs of known
#   complaints in the same hexagonal cell.  Cache hit → pass IDs as an IN-
#   list filter to the DB query, skipping a full geo index scan.
#   Cache miss → DB query scans the geo index (still fast via GiST index).
#
# Layer 2 — PostGIS geo filter  (part of the single DB query)
#   ST_DWithin restricts candidates to within geo_radius_meters of the new
#   complaint's location.  Uses the GiST index on complaints.location.
#
# Layer 3 — pgvector cosine similarity  (part of the same DB query)
#   `embedding <=> $1::vector` computes cosine distance (0=identical, 2=opposite).
#   `1 - distance` gives similarity (1=identical, -1=opposite).
#   Results are ordered by distance so the closest match comes first.
#   Uses the HNSW index on complaints.embedding for approximate nearest-neighbour.
#
# DECISION LOGIC
# ──────────────
#   similarity >= cosine_threshold_auto (0.80 by default)
#       → Clearly the same issue.  Merge into existing group. status='grouped'
#
#   cosine_threshold_review (0.70) <= similarity < cosine_threshold_auto
#       → Possibly the same issue.  Merge but flag for staff review.
#         status='pending_review'
#
#   similarity < cosine_threshold_review (or no candidates)
#       → New unique issue.  Create a fresh group. status='standalone'
#
# COORDINATE ORDER GOTCHA
# ───────────────────────
# PostGIS: ST_MakePoint(longitude, latitude) — X (east-west) before Y (north-south)
# H3:      h3.geo_to_h3(latitude, longitude) — the opposite order
# All function calls in this file follow these conventions explicitly.
# ─────────────────────────────────────────────────────────────────────────────

import time
from uuid import UUID

import asyncpg
import structlog
from redis.asyncio import Redis

from app.config import Settings
from app.services.redis_cache import cache_add, cache_lookup

logger = structlog.get_logger()

# ── SQL templates ─────────────────────────────────────────────────────────────
#
# One query handles both the "cache hit" path (candidate ID filter) and the
# "cache miss" path (full geo scan).  The optional filter:
#   AND ($7::uuid[] IS NULL OR id = ANY($7::uuid[]))
# evaluates the IS NULL branch in constant time when candidate_uuids is None,
# so PostgreSQL uses the GiST index for the geo filter and the HNSW index for
# the vector ORDER BY in both cases.
#
# Parameters:
#   $1 = embedding_str  (e.g. "[0.12, -0.34, ...]" cast to VECTOR)
#   $2 = category       (restrict to same complaint type)
#   $3 = window_days    (integer, multiplied by INTERVAL '1 day')
#   $4 = longitude      (ST_MakePoint takes lng first!)
#   $5 = latitude
#   $6 = radius_m       (metres, cast to geography for ST_DWithin)
#   $7 = candidate_uuids  (NULL → skip filter; list[UUID] → restrict to cache hits)
_GEO_CANDIDATES_SQL = """
SELECT
    id,
    group_id,
    status,
    1 - (embedding <=> $1::vector) AS similarity
FROM complaints
WHERE category = $2
  AND created_at > NOW() - ($3 * INTERVAL '1 day')
  AND ST_DWithin(
      location::geography,
      ST_SetSRID(ST_MakePoint($4, $5), 4326)::geography,
      $6
  )
  AND status != 'resolved'
  AND ($7::uuid[] IS NULL OR id = ANY($7::uuid[]))
ORDER BY embedding <=> $1::vector
LIMIT 20
"""

# Create a new complaint group.  city_id and department_id both receive the
# same tenant UUID (schema design: one UUID represents a city+department pair).
# centroid is seeded with the first complaint's location and updated as more
# complaints are merged in.
_INSERT_GROUP_SQL = """
INSERT INTO complaint_groups (
    city_id, department_id, category,
    representative_id, complaint_count, centroid, status,
    first_reported_at, last_reported_at
) VALUES (
    $1, $2, $3, $4, 1,
    ST_SetSRID(ST_MakePoint($5, $6), 4326),
    'open', NOW(), NOW()
)
RETURNING id
"""

# Link a complaint to a group with its similarity score.
# ON CONFLICT DO NOTHING prevents duplicates if the same complaint is somehow
# processed twice (idempotent).
_INSERT_MEMBER_SQL = """
INSERT INTO complaint_group_members (complaint_id, group_id, similarity_score)
VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING
"""

# Update the complaint's group_id and status after it has been grouped.
_UPDATE_COMPLAINT_GROUP_SQL = """
UPDATE complaints
SET group_id = $2, status = $3, updated_at = NOW()
WHERE id = $1
"""

# Maintain the group's aggregate stats after a new complaint joins:
#   complaint_count  — total complaints in the group
#   last_reported_at — time of the most recent complaint
#   centroid         — spatial average of all complaint locations, recalculated
#                      by collecting the existing centroid and the new point
#                      into a geometry collection and taking the centroid of that.
_UPDATE_GROUP_MERGE_SQL = """
UPDATE complaint_groups
SET
    complaint_count = complaint_count + 1,
    last_reported_at = NOW(),
    centroid = ST_Centroid(
        ST_Collect(centroid, ST_SetSRID(ST_MakePoint($3, $4), 4326))
    )
WHERE id = $2
"""

# For standalone complaints (no match found), create a fresh group and set
# the complaint's status to 'standalone' (distinct from 'open').
_UPDATE_COMPLAINT_STANDALONE_SQL = """
UPDATE complaints
SET group_id = $2, status = 'standalone', updated_at = NOW()
WHERE id = $1
"""


async def _find_geo_candidates(
    conn: asyncpg.Connection,
    category: str,
    lat: float,
    lng: float,
    radius_m: float,
    window_days: int,
    embedding_str: str,
    candidate_ids: set[str],
) -> list[asyncpg.Record]:
    # Convert the set of string UUIDs from Redis into a list of UUID objects
    # for asyncpg.  Passing None tells PostgreSQL the optional filter is absent.
    candidate_uuids = [UUID(cid) for cid in candidate_ids] if candidate_ids else None
    t0 = time.perf_counter()
    rows = await conn.fetch(
        _GEO_CANDIDATES_SQL,
        embedding_str,
        category,
        window_days,
        lng,        # ST_MakePoint(longitude, latitude) — lng first!
        lat,
        radius_m,
        candidate_uuids,
    )
    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    logger.debug(
        "geo_candidates_fetched",
        category=category,
        lat=lat,
        lng=lng,
        radius_m=radius_m,
        window_days=window_days,
        used_cache_filter=candidate_uuids is not None,
        cache_pool_size=len(candidate_ids),
        db_results=len(rows),
        query_ms=elapsed_ms,
    )
    return rows


async def _create_group(
    conn: asyncpg.Connection,
    city_id: str,
    dept_id: str,
    category: str,
    complaint_id: str,
    lat: float,
    lng: float,
) -> str:
    # Insert a new complaint_groups row and return the generated UUID.
    # The complaint itself is set as the representative (first reporter).
    row = await conn.fetchrow(
        _INSERT_GROUP_SQL,
        city_id,
        dept_id,
        category,
        UUID(complaint_id),
        lng,    # ST_MakePoint(longitude, latitude)
        lat,
    )
    new_group_id = str(row["id"])
    logger.info("group_created", group_id=new_group_id, category=category, tenant_id=city_id)
    return new_group_id


async def _add_to_group(
    conn: asyncpg.Connection,
    complaint_id: str,
    group_id: str,
    similarity: float,
    lat: float,
    lng: float,
    new_status: str,
) -> None:
    # Three sequential writes to merge a complaint into an existing group:
    #   1. complaint_group_members — create the many-to-many link
    #   2. complaints — set group_id and status
    #   3. complaint_groups — increment counter and move centroid
    # All three run inside the same transaction (opened by get_connection),
    # so they either all succeed or all roll back.
    complaint_uuid = UUID(complaint_id)
    group_uuid = UUID(group_id)
    logger.debug(
        "group_merge_start",
        complaint_id=complaint_id,
        group_id=group_id,
        new_status=new_status,
        similarity=round(similarity, 4),
    )
    await conn.execute(_INSERT_MEMBER_SQL, complaint_uuid, group_uuid, similarity)
    await conn.execute(_UPDATE_COMPLAINT_GROUP_SQL, complaint_uuid, group_uuid, new_status)
    await conn.execute(_UPDATE_GROUP_MERGE_SQL, complaint_uuid, group_uuid, lng, lat)
    logger.debug("group_merge_done", complaint_id=complaint_id, group_id=group_id)


async def run_grouping(
    conn: asyncpg.Connection,
    r: Redis,
    complaint_id: str,
    tenant_id: str,
    category: str,
    embedding_str: str,
    lat: float,
    lng: float,
    h3_cell: int,
    settings: Settings,
) -> dict:
    # Orchestrates the full three-layer pipeline and returns a summary dict:
    #   {"group_id": str, "status": str, "similarity_score": float|None}
    #
    # This function is called within the same DB transaction that inserted the
    # complaint, so the complaint row exists and is visible to our queries.
    t0 = time.perf_counter()
    logger.info(
        "grouping_start",
        complaint_id=complaint_id,
        tenant_id=tenant_id,
        category=category,
        lat=lat,
        lng=lng,
        h3_cell=h3_cell,
        geo_radius_m=settings.geo_radius_meters,
        window_days=settings.grouping_window_days,
        threshold_auto=settings.cosine_threshold_auto,
        threshold_review=settings.cosine_threshold_review,
    )

    # ── Layer 1: Redis cache lookup ───────────────────────────────────────────
    # Get complaint IDs that were previously seen in this H3 cell + category.
    # These are pre-filtered candidates that skip the full PostGIS range scan.
    candidate_ids = await cache_lookup(r, tenant_id, category, h3_cell)
    logger.debug(
        "grouping_layer1_cache",
        complaint_id=complaint_id,
        cache_hit=bool(candidate_ids),
        candidates_from_cache=len(candidate_ids),
    )

    # ── Layers 2+3: PostGIS geo + pgvector similarity (single DB query) ───────
    candidates = await _find_geo_candidates(
        conn=conn,
        category=category,
        lat=lat,
        lng=lng,
        radius_m=settings.geo_radius_meters,
        window_days=settings.grouping_window_days,
        embedding_str=embedding_str,
        candidate_ids=candidate_ids,
    )

    # Remove the just-inserted complaint from its own candidate list.
    # It was inserted before this call so it appears in the geo scan results.
    candidates = [c for c in candidates if str(c["id"]) != complaint_id]

    if candidates:
        logger.debug(
            "grouping_layer3_similarities",
            complaint_id=complaint_id,
            candidate_count=len(candidates),
            top_similarities=[round(float(c["similarity"]), 4) for c in candidates[:5]],
        )

    # The DB query is already ordered by cosine distance (closest first), so
    # the first element is the best match.  We use max() here for clarity and
    # in case future logic changes the ordering.
    best = max(candidates, key=lambda c: float(c["similarity"]), default=None)
    best_similarity = float(best["similarity"]) if best is not None else 0.0

    logger.debug(
        "grouping_best_match",
        complaint_id=complaint_id,
        best_complaint_id=str(best["id"]) if best else None,
        best_similarity=round(best_similarity, 4),
        has_existing_group=bool(best and best["group_id"]),
        threshold_auto=settings.cosine_threshold_auto,
        threshold_review=settings.cosine_threshold_review,
    )

    # TTL for Redis cache entries = same window as the DB query so cache and
    # DB results stay in sync.
    ttl = settings.grouping_window_days * 86400

    # ── Decision: merge or create new group ───────────────────────────────────
    # Condition: there is a best match, it already belongs to a group, and the
    # similarity is at least at the "needs review" threshold.
    # The two merge outcomes (auto vs review) only differ in the status string,
    # so they share the same code path — just a ternary for the status.
    if best is not None and best["group_id"] and best_similarity >= settings.cosine_threshold_review:
        new_status = "grouped" if best_similarity >= settings.cosine_threshold_auto else "pending_review"
        group_id = str(best["group_id"])
        await _add_to_group(conn, complaint_id, group_id, best_similarity, lat, lng, new_status)
        await cache_add(r, tenant_id, category, h3_cell, complaint_id, ttl)
        elapsed_ms = round((time.perf_counter() - t0) * 1000)
        logger.info(
            "grouping_done",
            complaint_id=complaint_id,
            outcome=new_status,
            group_id=group_id,
            similarity=round(best_similarity, 4),
            total_ms=elapsed_ms,
        )
        return {"group_id": group_id, "status": new_status, "similarity_score": best_similarity}

    # No match above the review threshold — this complaint describes a new,
    # unique issue.  Create a fresh group seeded with this one complaint.
    group_id = await _create_group(conn, tenant_id, tenant_id, category, complaint_id, lat, lng)
    await conn.execute(_UPDATE_COMPLAINT_STANDALONE_SQL, UUID(complaint_id), UUID(group_id))
    await cache_add(r, tenant_id, category, h3_cell, complaint_id, ttl)
    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    logger.info(
        "grouping_done",
        complaint_id=complaint_id,
        outcome="standalone",
        group_id=group_id,
        best_similarity=round(best_similarity, 4),
        total_ms=elapsed_ms,
    )
    return {"group_id": group_id, "status": "standalone", "similarity_score": None}
