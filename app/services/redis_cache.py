# ─────────────────────────────────────────────────────────────────────────────
# app/services/redis_cache.py
#
# Layer 1 of the 3-layer grouping pipeline: Redis-based geo-hash cache.
#
# PURPOSE
# ───────
# Before hitting PostgreSQL with a geo + vector similarity query (expensive),
# we check a Redis set that tracks which complaint IDs are already known to
# exist in the same H3 hex cell and category.
#
# CACHE STRUCTURE
# ───────────────
# Key:   "{tenant_id}:{category}:{h3_cell_int}"
# Value: Redis SET of complaint UUID strings
# TTL:   grouping_window_days × 86400 seconds (same window as the DB query)
#
# When a new complaint arrives:
#   1. SMEMBERS the key → candidate UUID set (may be empty on cache miss)
#   2. Pass candidates to the DB query as an IN-list filter
#   3. After grouping, SADD the new complaint's ID + EXPIRE the key
#
# On cache miss (empty set), the DB query falls back to a full PostGIS scan
# within the geo radius — slightly slower but always correct.
#
# All Redis errors are swallowed: the cache is purely an optimisation.
# A Redis outage degrades performance (more DB work) but never breaks the API.
# ─────────────────────────────────────────────────────────────────────────────

import structlog
from redis.asyncio import Redis

logger = structlog.get_logger()


async def get_redis(redis_url: str) -> Redis:
    # Create the async Redis client and verify connectivity.
    # Redis.from_url parses "redis://host:port/db" and configures the client.
    # decode_responses=True: Redis returns bytes by default; this makes it
    # return plain Python strings, which is what we need for UUID comparisons.
    logger.info("redis_connecting", url=redis_url)
    r = Redis.from_url(redis_url, decode_responses=True)
    await r.ping()  # fails fast if Redis is unreachable at startup
    logger.info("redis_connected")
    return r


def _cache_key(tenant_id: str, category: str, h3_cell: int) -> str:
    # Namespace by tenant first so tenants can't interfere with each other's
    # cache even if they have complaints in the same physical H3 cell.
    return f"{tenant_id}:{category}:{h3_cell}"


async def cache_lookup(
    r: Redis,
    tenant_id: str,
    category: str,
    h3_cell: int,
) -> set[str]:
    # SMEMBERS returns all members of the set, or an empty set if the key
    # doesn't exist (cache miss).
    key = _cache_key(tenant_id, category, h3_cell)
    try:
        members = await r.smembers(key)
        result = set(members)
        if result:
            logger.debug("redis_cache_hit", key=key, candidate_count=len(result))
        else:
            logger.debug("redis_cache_miss", key=key)
        return result
    except Exception as exc:
        # Redis errors (network blip, timeout, etc.) fall through to a full
        # DB scan.  Log the error so ops can see if Redis is unhealthy.
        logger.warning("redis_cache_lookup_failed", key=key, error=str(exc))
        return set()


async def cache_add(
    r: Redis,
    tenant_id: str,
    category: str,
    h3_cell: int,
    complaint_id: str,
    ttl_seconds: int,
) -> None:
    # Use a Redis pipeline to send SADD + EXPIRE as a single round-trip.
    # transaction=False means it's a plain pipeline (no MULTI/EXEC), which
    # is fine here because atomicity between the two commands isn't critical —
    # worst case the TTL isn't updated, but the set still has correct members.
    key = _cache_key(tenant_id, category, h3_cell)
    try:
        async with r.pipeline(transaction=False) as pipe:
            pipe.sadd(key, complaint_id)   # add this complaint to the set
            pipe.expire(key, ttl_seconds)  # refresh the TTL on every write
            await pipe.execute()
        logger.debug("redis_cache_updated", key=key, complaint_id=complaint_id, ttl_seconds=ttl_seconds)
    except Exception as exc:
        # Non-fatal: the complaint was already persisted to the DB.
        # The next request will just have a stale cache.
        logger.warning("redis_cache_add_failed", key=key, complaint_id=complaint_id, error=str(exc))
