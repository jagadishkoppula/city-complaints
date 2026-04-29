# ─────────────────────────────────────────────────────────────────────────────
# app/schemas/tenant.py
#
# Pydantic models for tenant (city+department) create and read operations.
#
# Pydantic validates and coerces incoming JSON automatically when these models
# are used as FastAPI route handler parameters or response_model types.
# ─────────────────────────────────────────────────────────────────────────────

from datetime import datetime
from typing import Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl


class TenantCreate(BaseModel):
    # Request body for POST /tenants.
    # city + department together form the unique identity of a tenant.
    # The combination must be unique across the tenants table (enforced by DB
    # unique constraint; we catch UniqueViolationError and return 409).
    city: str = Field(..., max_length=100)
    department: str = Field(..., max_length=100)

    # Optional URL that receives POST webhooks after each complaint is grouped.
    # HttpUrl validates that the value is a well-formed URL — protects against
    # accidentally storing garbage strings that would silently fail at delivery.
    webhook_url: Optional[HttpUrl] = None


class TenantResponse(BaseModel):
    # Response shape for POST /tenants.
    # from_attributes=False (default) — we build this from a plain dict()
    # converted from the asyncpg Record, not from an ORM object.
    model_config = ConfigDict(from_attributes=False)

    id: UUID                          # auto-generated UUID, primary key
    city: str
    department: str
    webhook_url: Optional[str] = None # stored as str in DB; HttpUrl not needed here
    created_at: datetime
