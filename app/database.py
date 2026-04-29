# ─────────────────────────────────────────────────────────────────────────────
# app/database.py
#
# Low-level database utilities: connection pool lifecycle and the
# Row-Level Security (RLS) context manager.
#
# ARCHITECTURE — Multi-tenancy via PostgreSQL RLS
# ──────────────────────────────────────────────
# Every table has city_id and department_id columns.  PostgreSQL RLS policies
# on those tables check two session-local variables:
#
#   current_setting('app.city_id')
#   current_setting('app.department_id')
#
# When the appuser role (used by the app) runs any SELECT/INSERT/UPDATE,
# PostgreSQL silently adds  "WHERE city_id = <session var>"  to every query.
# This means a tenant can never see another tenant's rows — even if the
# application has a bug and forgets to add a WHERE clause.
#
# The variables must be set at the start of every transaction and are
# automatically cleared when the transaction ends (SET LOCAL semantics).
# ─────────────────────────────────────────────────────────────────────────────

from contextlib import asynccontextmanager
from typing import AsyncGenerator

import asyncpg

from app.config import Settings


async def create_pool(settings: Settings) -> asyncpg.Pool:
    # asyncpg.create_pool returns a pool of persistent connections.
    # min_size: connections created eagerly at startup — avoids the first-request
    #   TCP handshake + TLS negotiation latency.
    # max_size: if all connections are busy, new callers wait (back-pressure).
    return await asyncpg.create_pool(
        settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
    )


async def close_pool(pool: asyncpg.Pool) -> None:
    # Gracefully drain the pool: waits for in-flight queries to finish before
    # closing sockets.  Called during FastAPI shutdown lifespan.
    await pool.close()


@asynccontextmanager
async def get_connection(
    pool: asyncpg.Pool,
    city_id: str,
    department_id: str,
) -> AsyncGenerator[asyncpg.Connection, None]:
    # Borrow a connection from the pool, open a transaction, set the RLS
    # session variables, yield the connection to the caller, then commit
    # (or roll back on exception) and return the connection to the pool.
    #
    # Why a transaction wrapping the whole request?
    #   SET LOCAL only lasts until the end of the current transaction.  If the
    #   connection were returned to the pool without a wrapping transaction, the
    #   variables would persist into the next caller's query — a security leak.
    #   Opening a transaction here guarantees the variables are wiped when the
    #   `async with` block exits, regardless of success or error.
    async with pool.acquire() as conn:
        async with conn.transaction():
            # set_config(name, value, is_local=true) is equivalent to SET LOCAL
            # but works inside a single parameterised query.
            #
            # Why not two separate `await conn.execute("SET LOCAL ...", val)`?
            # asyncpg uses PostgreSQL's extended query protocol for parameterised
            # statements, which only allows ONE statement per protocol round-trip.
            # A semicolon-separated "SET LOCAL x=$1; SET LOCAL y=$2" raises a
            # protocol error.  set_config() is called as a normal SQL function
            # so both variables are set atomically in a single round-trip.
            await conn.execute(
                "SELECT set_config('app.city_id', $1, true),"
                "       set_config('app.department_id', $2, true)",
                city_id,
                department_id,
            )
            yield conn
            # transaction().__aexit__ commits here (or rolls back on exception).
            # The session variables are cleared by PostgreSQL as part of the
            # COMMIT/ROLLBACK, so the next borrower of this connection gets a
            # clean slate.
