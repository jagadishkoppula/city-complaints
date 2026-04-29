# ─────────────────────────────────────────────────────────────────────────────
# app/schemas/complaint.py
#
# Pydantic models for complaint create and read operations, plus a shared
# row-to-response converter used by both the complaints and groups routers.
# ─────────────────────────────────────────────────────────────────────────────

from datetime import datetime
from typing import Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, EmailStr, Field


class ComplaintCreate(BaseModel):
    # Request body for POST /complaints.
    # Pydantic validates all fields before the handler runs — no manual
    # validation code needed in the router.

    category: str = Field(..., max_length=50)   # e.g. "pothole", "noise"

    # title is optional — some complaint systems only have a description field.
    title: Optional[str] = None

    # Minimum 10 chars to avoid meaningless one-word descriptions that would
    # produce poor embeddings (and therefore poor grouping accuracy).
    description: str = Field(..., min_length=10)

    # WGS84 latitude/longitude.  Bounds are the physical limits of the Earth.
    latitude: float = Field(..., ge=-90.0, le=90.0)
    longitude: float = Field(..., ge=-180.0, le=180.0)

    address: Optional[str] = None               # human-readable street address
    photo_urls: list[str] = Field(default_factory=list)

    # Email is optional but validated as a proper address when provided.
    # Stored so staff can contact the submitter when the issue is resolved.
    submitter_email: Optional[EmailStr] = None


class ComplaintResponse(BaseModel):
    # Response shape for complaint endpoints and the members list in GroupResponse.
    # from_attributes=False: we build from dict(asyncpg_record), not an ORM model.
    model_config = ConfigDict(from_attributes=False)

    id: UUID
    city_id: UUID
    department_id: UUID                  # same value as city_id (schema design)
    category: str
    title: Optional[str] = None
    description: str
    latitude: float                      # decoded from ST_Y(location) in SQL
    longitude: float                     # decoded from ST_X(location) in SQL
    address: Optional[str] = None
    photo_urls: list[str] = Field(default_factory=list)

    # Set by the grouping pipeline after INSERT:
    #   None      → not yet grouped (status='open')
    #   <uuid>    → belongs to a complaint group
    group_id: Optional[UUID] = None

    # Lifecycle status:
    #   open           → just inserted, not yet grouped
    #   standalone     → unique issue, no similar complaints found
    #   grouped        → merged into a group automatically (similarity >= auto threshold)
    #   pending_review → similar enough to warrant staff review (review threshold <= sim < auto)
    #   in_progress    → staff are working on it
    #   resolved       → issue fixed
    status: str

    submitter_email: Optional[str] = None
    created_at: datetime
    updated_at: datetime


def complaint_row_to_response(row) -> ComplaintResponse:
    # Shared converter used by both app/routers/complaints.py and
    # app/routers/groups.py to turn an asyncpg Record into a ComplaintResponse.
    #
    # The only transformation needed: PostgreSQL returns NULL (Python None) for
    # an empty text[] column instead of an empty array.  We normalise it here
    # so callers always get a list, never None.
    data = dict(row)
    data["photo_urls"] = list(data.get("photo_urls") or [])
    return ComplaintResponse(**data)
