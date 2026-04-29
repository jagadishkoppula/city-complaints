# ─────────────────────────────────────────────────────────────────────────────
# app/routers/tenants.py
#
# Two endpoints that handle city onboarding and authentication:
#
#   POST /tenants       — create a new city+department account (admin only)
#   POST /auth/token    — exchange city+department name for a JWT Bearer token
#
# TENANT MODEL
# ────────────
# A "tenant" is a single (city, department) pair — e.g. ("New York", "Roads").
# Each pair gets one UUID that is used as both city_id and department_id in
# every complaints/groups row.  This dual-column design matches the RLS policy
# structure in the database migration.
#
# AUTH FLOW
# ─────────
# 1. Admin calls POST /tenants → tenant row created, UUID returned.
# 2. City's system calls POST /auth/token?city=...&department=... → JWT returned.
# 3. All subsequent API calls include "Authorization: Bearer <jwt>".
# 4. FastAPI's get_current_tenant dependency decodes the JWT and provides the
#    tenant dict to every route that needs it.
# ─────────────────────────────────────────────────────────────────────────────

import time
from datetime import datetime, timedelta, timezone

import asyncpg
import structlog
from fastapi import APIRouter, Depends, HTTPException, Request, status
from jose import jwt

from app.config import Settings, get_settings
from app.dependencies import verify_admin
from app.schemas.tenant import TenantCreate, TenantResponse

logger = structlog.get_logger()

router = APIRouter(tags=["tenants"])


@router.post("/tenants", response_model=TenantResponse, status_code=201)
async def create_tenant(
    body: TenantCreate,
    request: Request,
    _: None = Depends(verify_admin),       # enforces X-Admin-Secret header
    settings: Settings = Depends(get_settings),
) -> TenantResponse:
    # Use the raw pool directly (not get_db) because the tenants table sits
    # outside of RLS — there is no tenant context to set yet.
    # get_db would try to set RLS vars, but we don't have a JWT at this point.
    logger.info("tenant_create_attempt", city=body.city, department=body.department)
    pool: asyncpg.Pool = request.app.state.pool

    # Convert HttpUrl to string; asyncpg does not accept pydantic URL objects.
    webhook = str(body.webhook_url) if body.webhook_url else None
    try:
        t0 = time.perf_counter()
        async with pool.acquire() as conn:
            # INSERT ... RETURNING avoids a second SELECT for the generated id
            # and created_at timestamp.
            row = await conn.fetchrow(
                """
                INSERT INTO tenants (city, department, webhook_url)
                VALUES ($1, $2, $3)
                RETURNING id, city, department, webhook_url, created_at
                """,
                body.city,
                body.department,
                webhook,
            )
        elapsed_ms = round((time.perf_counter() - t0) * 1000)
    except asyncpg.UniqueViolationError:
        # The (city, department) unique constraint in the schema prevents
        # duplicate tenants.  Return 409 Conflict instead of 500.
        logger.warning(
            "tenant_create_conflict",
            city=body.city,
            department=body.department,
        )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Tenant '{body.city}/{body.department}' already exists",
        )
    tenant_id = str(row["id"])
    logger.info(
        "tenant_created",
        tenant_id=tenant_id,
        city=body.city,
        department=body.department,
        has_webhook=webhook is not None,
        db_ms=elapsed_ms,
    )
    return TenantResponse(**dict(row))


@router.post("/auth/token")
async def generate_token(
    city: str,
    department: str,
    request: Request,
    settings: Settings = Depends(get_settings),
) -> dict:
    # No auth required to get a token — any caller who knows the city and
    # department name can request one.  In production you'd add an API key
    # or client secret here.
    logger.info("token_request", city=city, department=department)
    pool: asyncpg.Pool = request.app.state.pool

    # Look up the tenant UUID.  If it doesn't exist, the city hasn't been
    # onboarded yet — return 404 rather than generating a token for nobody.
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id FROM tenants WHERE city = $1 AND department = $2",
            city,
            department,
        )
    if not row:
        logger.warning("token_tenant_not_found", city=city, department=department)
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Tenant '{city}/{department}' not found",
        )

    tenant_id = str(row["id"])
    expire = datetime.now(timezone.utc) + timedelta(minutes=settings.jwt_expire_minutes)

    # JWT payload:
    #   sub          — human-readable subject claim (for logs/audit)
    #   city_id      — tenant UUID, read by get_current_tenant for RLS
    #   department_id — same UUID (schema has both columns; both must match)
    #   exp          — expiry Unix timestamp; jose.jwt.decode enforces this
    payload = {
        "sub": f"{city}/{department}",
        "city_id": tenant_id,
        "department_id": tenant_id,   # intentionally identical to city_id
        "exp": expire,
    }
    token = jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)
    logger.info(
        "token_issued",
        tenant_id=tenant_id,
        city=city,
        department=department,
        expires_minutes=settings.jwt_expire_minutes,
    )
    return {"access_token": token, "token_type": "bearer"}
