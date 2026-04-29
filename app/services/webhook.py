# ─────────────────────────────────────────────────────────────────────────────
# app/services/webhook.py
#
# Outbound HTTP webhook delivery to tenant-configured endpoints.
#
# DESIGN
# ──────
# After a complaint is grouped, the tenant's system may need to react
# (e.g. update a CRM, notify staff, trigger a workflow).  Tenants register
# a webhook_url when their account is created.  We POST a JSON payload to
# that URL after every grouping decision.
#
# FIRE-AND-FORGET
# ───────────────
# The webhook is dispatched via asyncio.create_task() in the complaints
# router, so it does NOT block the HTTP response to the submitter.
# A slow or unreachable webhook endpoint should never make a citizen's
# complaint submission time out.
#
# ERROR HANDLING
# ──────────────
# All errors (timeout, non-2xx, network failure) are logged and swallowed.
# There is no retry logic — the webhook is best-effort.  If tenants need
# guaranteed delivery, they should implement their own retry from their side,
# or we could add an ARQ job here in future.
# ─────────────────────────────────────────────────────────────────────────────

from datetime import datetime, timezone

import asyncpg
import httpx
import structlog

logger = structlog.get_logger()


async def dispatch_webhook(
    webhook_url: str,
    payload: dict,
    timeout_seconds: int = 5,
) -> None:
    # Stamp the payload with a UTC timestamp so the receiver can deduplicate
    # or audit delivery order.
    payload = {**payload, "timestamp": datetime.now(timezone.utc).isoformat()}
    logger.info("webhook_dispatching", url=webhook_url, event=payload.get("event"))
    try:
        # httpx.AsyncClient is the async equivalent of the popular requests library.
        # We create a new client per call because this is fire-and-forget — there
        # is no long-lived session to reuse.  timeout= applies to the whole
        # request lifecycle (connect + send + read).
        async with httpx.AsyncClient(timeout=timeout_seconds) as client:
            response = await client.post(webhook_url, json=payload)
        if response.status_code >= 400:
            # Log non-2xx so ops can see if a tenant's endpoint is broken,
            # but don't raise — it's the tenant's problem to fix their endpoint.
            logger.warning(
                "webhook_non_2xx",
                url=webhook_url,
                status_code=response.status_code,
                elapsed_ms=round(response.elapsed.total_seconds() * 1000),
            )
        else:
            logger.info(
                "webhook_delivered",
                url=webhook_url,
                status_code=response.status_code,
                elapsed_ms=round(response.elapsed.total_seconds() * 1000),
            )
    except httpx.TimeoutException:
        # Tenant endpoint didn't respond within webhook_timeout_seconds.
        logger.error("webhook_timeout", url=webhook_url, timeout_seconds=timeout_seconds)
    except Exception as exc:
        # Catch-all: DNS failure, connection refused, SSL error, etc.
        logger.error("webhook_dispatch_failed", url=webhook_url, error=str(exc))


async def dispatch_grouping_webhook(
    webhook_url: str,
    complaint_id: str,
    grouping_result: dict,
    timeout_seconds: int,
) -> None:
    # Convenience wrapper that owns the "complaint.grouped" payload shape.
    # Centralising the payload structure here (rather than inline in both the
    # router and the worker) ensures both paths always send identical payloads.
    await dispatch_webhook(
        webhook_url=webhook_url,
        payload={
            "event": "complaint.grouped",
            "complaint_id": complaint_id,
            "group_id": grouping_result.get("group_id"),
            "status": grouping_result.get("status"),
            "similarity_score": grouping_result.get("similarity_score"),
        },
        timeout_seconds=timeout_seconds,
    )


async def get_tenant_webhook_url(conn: asyncpg.Connection, tenant_id: str) -> str | None:
    # Look up whether this tenant has a webhook configured.
    # Returns None if the tenant row doesn't exist or webhook_url is NULL.
    # Called at the end of POST /complaints — uses the same RLS-scoped
    # connection so it only finds the tenant belonging to the current request.
    row = await conn.fetchrow("SELECT webhook_url FROM tenants WHERE id = $1", tenant_id)
    return row["webhook_url"] if row else None
