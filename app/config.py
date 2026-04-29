# ─────────────────────────────────────────────────────────────────────────────
# app/config.py
#
# Central configuration for the entire application.
#
# pydantic-settings reads values from the environment (or a .env file) and
# validates/coerces them into the correct Python types.  Every service that
# needs a tunable value imports `get_settings()` rather than reading
# os.environ directly, so all configuration is in one place and type-safe.
# ─────────────────────────────────────────────────────────────────────────────

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Tell pydantic-settings to load from a .env file in the working directory.
    # Values in actual environment variables always take precedence over .env.
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    # ── Database ──────────────────────────────────────────────────────────────
    # asyncpg DSN: postgresql://user:password@host:port/dbname
    # Points to the PostgreSQL container in docker-compose.
    database_url: str

    # ── Redis ─────────────────────────────────────────────────────────────────
    # Used by both the FastAPI app (Layer 1 cache) and the ARQ background worker.
    redis_url: str

    # ── JWT ───────────────────────────────────────────────────────────────────
    # jwt_secret: symmetric key used to both sign and verify tokens.
    #   Must be a long random string in production — anyone with this value
    #   can forge a token for any tenant.
    # jwt_algorithm: HS256 = HMAC-SHA256.  Kept in config so you can swap to
    #   RS256 (asymmetric) without touching code.
    # jwt_expire_minutes: 1440 = 24 hours.  Clients must re-call /auth/token
    #   after expiry.
    jwt_secret: str
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    # ── Embedding model ───────────────────────────────────────────────────────
    # HuggingFace sentence-transformers model name.  The model is downloaded
    # once on first run and cached in ~/.cache/huggingface.
    # all-MiniLM-L6-v2: 80 MB, 384-dimensional vectors, ~15 ms CPU inference.
    embedding_model: str = "all-MiniLM-L6-v2"

    # ── Grouping thresholds ───────────────────────────────────────────────────
    # geo_radius_meters: PostGIS ST_DWithin radius.  Only complaints within
    #   this distance of the new one are considered duplicates.
    # cosine_threshold_auto: similarity >= this → complaints are the same issue,
    #   automatically merged into the same group (status = 'grouped').
    # cosine_threshold_review: similarity >= this but < auto → possibly the
    #   same issue, flagged for staff review (status = 'pending_review').
    # h3_resolution: H3 hexagonal cell resolution.  Resolution 10 = ~93 m cells.
    #   Complaints in the same H3 cell share a Redis cache key, so the cache
    #   lookup pre-filters candidates before hitting the database.
    # grouping_window_days: How many days back to look for existing complaints.
    #   Prevents a 6-month-old closed pothole from matching a brand-new one.
    geo_radius_meters: float = 200.0
    cosine_threshold_auto: float = 0.80
    cosine_threshold_review: float = 0.70
    h3_resolution: int = 10
    grouping_window_days: int = 30

    # ── Admin ─────────────────────────────────────────────────────────────────
    # A static shared secret passed in the X-Admin-Secret HTTP header.
    # Required to call POST /tenants (city onboarding).  Separate from JWT so
    # the onboarding endpoint works before any tenant exists.
    admin_secret: str

    # ── Webhook ───────────────────────────────────────────────────────────────
    # How long to wait for a tenant's webhook endpoint to respond before giving
    # up.  Kept short so a slow downstream doesn't delay the complaint response.
    webhook_timeout_seconds: int = 5

    # ── DB connection pool ────────────────────────────────────────────────────
    # asyncpg maintains a pool of persistent connections.
    # min_size: connections kept alive even when idle (avoids cold-start latency).
    # max_size: hard cap; requests above this wait for a free slot.
    db_pool_min_size: int = 2
    db_pool_max_size: int = 10


@lru_cache
def get_settings() -> Settings:
    # lru_cache ensures Settings() is only constructed once per process.
    # FastAPI's Depends(get_settings) calls this on every request, but because
    # of lru_cache it returns the same cached instance each time — no repeated
    # .env parsing.
    return Settings()
