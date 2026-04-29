# ─────────────────────────────────────────────────────────────────────────────
# app/dependencies.py
#
# FastAPI dependency functions injected into route handlers via Depends().
#
# There are three dependencies here:
#   get_current_tenant  — validates the JWT Bearer token, returns tenant info
#   get_db              — acquires a DB connection with RLS vars pre-set
#   verify_admin        — checks the X-Admin-Secret header for admin routes
#
# The dependency graph for a typical complaint endpoint looks like:
#
#   route handler
#     └── get_db
#           └── get_current_tenant   (decodes JWT → tenant dict)
#                 └── oauth2_scheme  (extracts Bearer token from Authorization header)
# ─────────────────────────────────────────────────────────────────────────────

import secrets
from collections.abc import AsyncGenerator

import asyncpg
import structlog
from fastapi import Depends, Header, HTTPException, Request, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt

from app.config import Settings, get_settings
from app.database import get_connection

logger = structlog.get_logger()

# OAuth2PasswordBearer reads the "Authorization: Bearer <token>" header and
# returns the raw token string.  tokenUrl tells the OpenAPI UI where to get
# a token — it does NOT enforce that the token was issued by that URL.
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")

# Pre-built exception reused in multiple places so the response is consistent.
_CREDENTIALS_EXCEPTION = HTTPException(
    status_code=status.HTTP_401_UNAUTHORIZED,
    detail="Could not validate credentials",
    headers={"WWW-Authenticate": "Bearer"},
    # WWW-Authenticate header is required by RFC 6750 so HTTP clients know
    # they should retry with a valid Bearer token.
)


async def get_current_tenant(
    token: str = Depends(oauth2_scheme),
    settings: Settings = Depends(get_settings),
) -> dict:
    # Decode and validate the JWT.  jose.jwt.decode:
    #   - verifies the signature using jwt_secret
    #   - checks the exp claim (raises JWTError if expired)
    #   - returns the payload dict on success
    #
    # The payload must contain city_id and department_id — both hold the same
    # tenant UUID (see schema design: one UUID per city+department pair).
    # The `sub` claim is a human-readable "{city}/{department}" string used
    # only for logging.
    try:
        payload = jwt.decode(token, settings.jwt_secret, algorithms=[settings.jwt_algorithm])
        city_id: str = payload.get("city_id")
        department_id: str = payload.get("department_id")
        sub: str = payload.get("sub")
        if not city_id or not department_id:
            # Token was signed correctly but is missing required claims.
            logger.warning("auth_missing_claims", sub=sub)
            raise _CREDENTIALS_EXCEPTION
        logger.debug("auth_tenant_resolved", sub=sub, tenant_id=city_id)
        return {"city_id": city_id, "department_id": department_id, "sub": sub}
    except JWTError as exc:
        # Covers: expired tokens, wrong signature, malformed header/payload.
        logger.warning("auth_jwt_invalid", error=str(exc))
        raise _CREDENTIALS_EXCEPTION


async def get_db(
    request: Request,
    tenant: dict = Depends(get_current_tenant),
) -> AsyncGenerator[asyncpg.Connection, None]:
    # Borrow a connection from the pool and set the RLS session variables so
    # every query in this request is automatically scoped to the tenant.
    #
    # request.app.state.pool is set during lifespan startup in main.py.
    # We don't use Depends(get_settings) + create_pool here because the pool
    # is a shared, long-lived resource — we just read the reference off app.state.
    pool: asyncpg.Pool = request.app.state.pool
    logger.debug("db_connection_acquiring", tenant_id=tenant["city_id"])
    async with get_connection(pool, tenant["city_id"], tenant["department_id"]) as conn:
        logger.debug("db_connection_acquired_rls_set", tenant_id=tenant["city_id"])
        yield conn  # ← connection is available to the route handler here
    logger.debug("db_connection_released", tenant_id=tenant["city_id"])
    # When the `async with` exits (after yield returns), the connection's
    # transaction is committed and the connection is returned to the pool.


async def verify_admin(
    x_admin_secret: str = Header(..., alias="X-Admin-Secret"),
    settings: Settings = Depends(get_settings),
) -> None:
    # Compare the header value against the configured secret using a
    # constant-time comparison.  secrets.compare_digest prevents timing
    # attacks where an attacker could measure how long the comparison takes
    # to deduce characters of the secret one byte at a time.
    if not secrets.compare_digest(x_admin_secret, settings.admin_secret):
        logger.warning("admin_auth_failed")
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid admin secret")
    logger.debug("admin_auth_ok")
