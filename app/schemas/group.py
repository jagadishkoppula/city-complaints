# ─────────────────────────────────────────────────────────────────────────────
# app/schemas/group.py
#
# Pydantic models for complaint group read and status-update operations.
# ─────────────────────────────────────────────────────────────────────────────

from datetime import datetime
from typing import Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.complaint import ComplaintResponse


class GroupResponse(BaseModel):
    # Response shape for GET /complaint-groups and GET /complaint-groups/{id}.
    model_config = ConfigDict(from_attributes=False)

    id: UUID
    city_id: UUID
    department_id: UUID           # same value as city_id (schema design)
    category: str                 # e.g. "pothole", "graffiti"

    # The complaint that created the group — acts as the canonical reference.
    # nullable because it could theoretically be deleted after group creation.
    representative_id: Optional[UUID] = None

    complaint_count: int          # maintained by _add_to_group in grouping.py
    status: str                   # open | in_progress | resolved

    first_reported_at: datetime   # when the group was created (first complaint)
    last_reported_at: datetime    # updated each time a new complaint joins

    # Only populated by GET /complaint-groups/{id} (the detail endpoint).
    # The list endpoint leaves this None to avoid fetching thousands of
    # member complaints when the caller only wants the group list.
    members: Optional[list[ComplaintResponse]] = None


class GroupStatusUpdate(BaseModel):
    # Request body for PATCH /complaint-groups/{id}/status.
    # The pattern constraint rejects any value not in the allowed set,
    # returning a 422 Unprocessable Entity before the handler runs.
    status: str = Field(..., pattern="^(open|in_progress|resolved)$")
