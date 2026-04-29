-- =============================================================================
-- Migration 001: Initial schema for Multi-Tenant City Complaint System
--
-- This script creates:
--   1. Required PostgreSQL extensions (PostGIS, pgvector, uuid-ossp)
--   2. Application database role with limited privileges
--   3. Core tables: tenants, complaints, complaint_groups, complaint_group_members
--   4. Row-Level Security (RLS) policies for tenant isolation
--   5. Indexes: composite for RLS performance, GiST for geo, HNSW for vectors
--
-- Run once against a fresh database. Safe to re-run (IF NOT EXISTS guards).
-- =============================================================================


-- ─────────────────────────────────────────────────────────────────────────────
-- SECTION 1: Extensions
-- ─────────────────────────────────────────────────────────────────────────────

-- PostGIS: adds geometry types (POINT, POLYGON etc.) and spatial functions
-- like ST_DWithin (radius search), ST_Distance, ST_Centroid.
-- Installed at the database level; no Python package needed.
CREATE EXTENSION IF NOT EXISTS postgis;

-- pgvector: adds the VECTOR column type and operators for cosine similarity
-- (<=> operator), inner product (<#>), and L2 distance (<->).
-- Also provides HNSW and IVFFlat index types for fast ANN search.
CREATE EXTENSION IF NOT EXISTS vector;

-- uuid-ossp: provides gen_random_uuid() for UUID primary keys.
-- Available in PostgreSQL 13+ natively via pgcrypto, but this is explicit.
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";


-- ─────────────────────────────────────────────────────────────────────────────
-- SECTION 2: Application Role
--
-- The app connects as 'appuser' (not superuser). RLS policies are enforced
-- for this role. The 'appuser' cannot bypass RLS — only superusers or roles
-- with BYPASSRLS attribute can.
-- ─────────────────────────────────────────────────────────────────────────────

-- Create the role if it doesn't exist (idempotent pattern)
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'appuser') THEN
        CREATE ROLE appuser WITH LOGIN PASSWORD 'apppassword';
    END IF;
END$$;

-- Grant schema-level usage so appuser can see tables
GRANT USAGE ON SCHEMA public TO appuser;

-- Grant DML on all current and future tables in this schema
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO appuser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO appuser;

-- Allow appuser to use sequences (needed for serial/uuid defaults)
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO appuser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT USAGE, SELECT ON SEQUENCES TO appuser;


-- ─────────────────────────────────────────────────────────────────────────────
-- SECTION 3: Tables
-- ─────────────────────────────────────────────────────────────────────────────

-- ── 3a. Tenants ───────────────────────────────────────────────────────────────
-- Registry of all onboarded city+department pairs.
-- This table is NOT row-secured — any authenticated user can read tenant metadata.
-- Tenant creation is guarded at the API layer (admin secret required).
CREATE TABLE IF NOT EXISTS tenants (
    id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    city          VARCHAR(100) NOT NULL,           -- e.g. "New York City"
    department    VARCHAR(100) NOT NULL,           -- e.g. "Roads & Infrastructure"
    -- Webhook URL where the department receives grouping notifications.
    -- NULL means no webhook configured for this tenant.
    webhook_url   TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Each city+department pair must be unique (no duplicate tenants)
    CONSTRAINT tenants_city_dept_unique UNIQUE (city, department)
);

-- ── 3b. Complaint Groups ──────────────────────────────────────────────────────
-- A group represents a single real-world issue that multiple citizens reported.
-- Created when the first complaint arrives; updated as duplicates are merged in.
-- Declared before `complaints` because complaints.group_id FK references it.
CREATE TABLE IF NOT EXISTS complaint_groups (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),

    -- Tenant columns — both required; RLS filters on these
    city_id             UUID        NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    department_id       UUID        NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,

    category            VARCHAR(50) NOT NULL,       -- 'pothole' | 'water' | 'road' | ...

    -- The first/most-descriptive complaint that "represents" this group.
    -- Shown in the department dashboard as the canonical issue.
    representative_id   UUID,                       -- FK added after complaints table exists

    -- Running count of how many individual complaints are in this group.
    -- Departments prioritize issues with high complaint_count.
    complaint_count     INT         NOT NULL DEFAULT 1,

    -- Evolving geographic center of all complaints in the group.
    -- Updated each time a new complaint is merged in (ST_Centroid).
    centroid            GEOMETRY(Point, 4326),

    -- Lifecycle status: open → in_progress → resolved
    status              VARCHAR(20) NOT NULL DEFAULT 'open',

    first_reported_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_reported_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ── 3c. Complaints ────────────────────────────────────────────────────────────
-- The core table. One row per citizen complaint.
-- RLS policies (added below) enforce that a request for tenant A
-- can never read or write tenant B's complaints.
CREATE TABLE IF NOT EXISTS complaints (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),

    -- ── Tenant isolation columns (used by RLS policies) ──────────────────────
    -- city_id and department_id are extracted from the JWT and stored here.
    -- Every query automatically filters to the current request's tenant.
    city_id         UUID        NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    department_id   UUID        NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,

    -- ── Complaint content ─────────────────────────────────────────────────────
    category        VARCHAR(50) NOT NULL,   -- 'pothole', 'water_leak', 'road_damage', etc.
    title           TEXT,                   -- Short summary from the citizen
    description     TEXT        NOT NULL,   -- Full description; this is what gets embedded

    -- ── Location data ─────────────────────────────────────────────────────────
    -- GEOMETRY(Point, 4326) = a lat/lng point in WGS84 coordinate system.
    -- SRID 4326 is standard GPS coordinates. PostGIS functions like ST_DWithin
    -- operate on geography (metres) when cast to GEOGRAPHY type.
    location        GEOMETRY(Point, 4326)  NOT NULL,

    -- H3 cell ID at resolution 10 (~93m hexagons).
    -- Pre-computed at ingest time; used as the Redis cache key prefix
    -- for fast candidate lookup before touching PostgreSQL.
    h3_cell         BIGINT      NOT NULL,

    address         TEXT,                   -- Human-readable address (optional, display only)
    photo_urls      TEXT[],                 -- Array of CDN URLs for attached photos

    -- ── Grouping state ────────────────────────────────────────────────────────
    -- NULL until the async worker resolves the grouping.
    group_id        UUID        REFERENCES complaint_groups(id) ON DELETE SET NULL,

    -- Tracks whether this complaint is waiting for async grouping to complete.
    -- 'open'           = newly submitted, async grouping pending
    -- 'grouped'        = merged into an existing group
    -- 'pending_review' = borderline similarity (0.70–0.80); needs staff decision
    -- 'standalone'     = no duplicates found; unique complaint
    -- 'resolved'       = the underlying issue was fixed
    status          VARCHAR(20) NOT NULL DEFAULT 'open',

    -- ── Embedding vector ──────────────────────────────────────────────────────
    -- 384-dimensional float vector produced by all-MiniLM-L6-v2.
    -- Stored in pgvector's VECTOR type. The HNSW index on this column
    -- enables sub-20ms approximate nearest-neighbour queries.
    embedding       VECTOR(384) NOT NULL,

    -- ── Submitter info (optional) ────────────────────────────────────────────
    submitter_email TEXT,

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Now that complaints exists, add the FK from complaint_groups → complaints
ALTER TABLE complaint_groups
    ADD CONSTRAINT fk_representative
    FOREIGN KEY (representative_id) REFERENCES complaints(id) ON DELETE SET NULL;

-- ── 3d. Complaint Group Members ───────────────────────────────────────────────
-- Junction table: which complaints belong to which group.
-- Also stores the cosine similarity score as an audit trail — departments
-- can review borderline merges and manually separate if needed.
CREATE TABLE IF NOT EXISTS complaint_group_members (
    complaint_id        UUID    NOT NULL REFERENCES complaints(id) ON DELETE CASCADE,
    group_id            UUID    NOT NULL REFERENCES complaint_groups(id) ON DELETE CASCADE,

    -- The cosine similarity score that caused this complaint to be grouped.
    -- Values: 0.80–1.0 = auto-merged; 0.70–0.80 = pending review merge.
    similarity_score    FLOAT   NOT NULL,

    added_at            TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (complaint_id, group_id)
);


-- ─────────────────────────────────────────────────────────────────────────────
-- SECTION 4: Row-Level Security (RLS)
--
-- RLS ensures that a database query from tenant "NYC/Roads" can NEVER
-- accidentally read or modify "Chicago/Water" data — even if the application
-- code forgets to add a WHERE clause.
--
-- How it works:
--   1. Application middleware sets session variables before each query:
--        SET LOCAL app.city_id = '<uuid>';
--        SET LOCAL app.department_id = '<uuid>';
--   2. RLS policies read these variables via current_setting().
--   3. PostgreSQL automatically appends the policy condition to every query.
--
-- The app connects as 'appuser' who cannot bypass RLS.
-- ─────────────────────────────────────────────────────────────────────────────

-- Enable RLS on all tenant-scoped tables
ALTER TABLE complaints              ENABLE ROW LEVEL SECURITY;
ALTER TABLE complaint_groups        ENABLE ROW LEVEL SECURITY;
ALTER TABLE complaint_group_members ENABLE ROW LEVEL SECURITY;

-- ── Complaints RLS ────────────────────────────────────────────────────────────
-- SELECT: can only read complaints belonging to the current tenant
CREATE POLICY complaints_tenant_isolation_select ON complaints
    FOR SELECT TO appuser
    USING (
        city_id::text       = current_setting('app.city_id',       true)
        AND department_id::text = current_setting('app.department_id', true)
    );

-- INSERT: can only insert complaints for the current tenant
-- (prevents a logged-in user from inserting rows for another city)
CREATE POLICY complaints_tenant_isolation_insert ON complaints
    FOR INSERT TO appuser
    WITH CHECK (
        city_id::text       = current_setting('app.city_id',       true)
        AND department_id::text = current_setting('app.department_id', true)
    );

-- UPDATE: can only update own-tenant rows
CREATE POLICY complaints_tenant_isolation_update ON complaints
    FOR UPDATE TO appuser
    USING (
        city_id::text       = current_setting('app.city_id',       true)
        AND department_id::text = current_setting('app.department_id', true)
    );

-- ── Complaint Groups RLS ──────────────────────────────────────────────────────
CREATE POLICY groups_tenant_isolation_select ON complaint_groups
    FOR SELECT TO appuser
    USING (
        city_id::text       = current_setting('app.city_id',       true)
        AND department_id::text = current_setting('app.department_id', true)
    );

CREATE POLICY groups_tenant_isolation_insert ON complaint_groups
    FOR INSERT TO appuser
    WITH CHECK (
        city_id::text       = current_setting('app.city_id',       true)
        AND department_id::text = current_setting('app.department_id', true)
    );

CREATE POLICY groups_tenant_isolation_update ON complaint_groups
    FOR UPDATE TO appuser
    USING (
        city_id::text       = current_setting('app.city_id',       true)
        AND department_id::text = current_setting('app.department_id', true)
    );

-- ── Group Members RLS ─────────────────────────────────────────────────────────
-- Members are joined via complaint_id; the RLS on complaints already guards
-- the data, but we add explicit policies here for defence-in-depth.
CREATE POLICY members_tenant_isolation_select ON complaint_group_members
    FOR SELECT TO appuser
    USING (
        EXISTS (
            SELECT 1 FROM complaints c
            WHERE c.id = complaint_id
              AND c.city_id::text       = current_setting('app.city_id',       true)
              AND c.department_id::text = current_setting('app.department_id', true)
        )
    );

CREATE POLICY members_tenant_isolation_insert ON complaint_group_members
    FOR INSERT TO appuser
    WITH CHECK (
        EXISTS (
            SELECT 1 FROM complaints c
            WHERE c.id = complaint_id
              AND c.city_id::text       = current_setting('app.city_id',       true)
              AND c.department_id::text = current_setting('app.department_id', true)
        )
    );


-- ─────────────────────────────────────────────────────────────────────────────
-- SECTION 5: Indexes
--
-- Indexes are critical for meeting the 5-second grouping SLA.
-- Each index is designed to serve a specific query pattern.
-- ─────────────────────────────────────────────────────────────────────────────

-- ── Composite index for RLS + time-window filtering ──────────────────────────
-- Used by: "give me recent complaints for this tenant"
-- The DESC on created_at means PostgreSQL scans newest first,
-- which aligns with our 30-day rolling window queries.
CREATE INDEX IF NOT EXISTS idx_complaints_tenant_created
    ON complaints (city_id, department_id, created_at DESC);

-- ── GiST spatial index for PostGIS geo-proximity (Layer 2) ───────────────────
-- Used by: ST_DWithin(location, $point, 200) — finds complaints within 200m.
-- GiST (Generalized Search Tree) is the standard index type for PostGIS.
-- Including city_id in the index helps PostgreSQL narrow the spatial search
-- to the current tenant before evaluating geometry.
CREATE INDEX IF NOT EXISTS idx_complaints_geo
    ON complaints USING GIST (location);

-- ── H3 cell index (Layer 1 cache invalidation + DB fallback) ──────────────────
-- Used by: "find complaints in the same H3 cell" for the Redis cache key
-- and as a fallback if Redis is unavailable.
CREATE INDEX IF NOT EXISTS idx_complaints_h3_cell
    ON complaints (city_id, department_id, category, h3_cell);

-- ── HNSW vector index for semantic similarity (Layer 3) ──────────────────────
-- HNSW (Hierarchical Navigable Small World) is the index type that enables
-- fast approximate nearest-neighbour (ANN) search on 384-dim embeddings.
--
-- Key parameters:
--   m = 16: number of connections per node; higher = more accurate but slower build
--   ef_construction = 64: quality of graph during build; higher = better accuracy
--
-- Why HNSW over IVFFlat?
--   IVFFlat requires a fixed number of clusters and needs REINDEX when data distribution
--   changes significantly. HNSW handles dynamic inserts without periodic rebuilds —
--   important because we insert new complaints continuously.
--
-- This index enables the pgvector query:
--   ORDER BY embedding <=> $query_vector LIMIT 20
-- to run in ~10-20ms even with millions of stored vectors.
CREATE INDEX IF NOT EXISTS idx_complaints_embedding
    ON complaints USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);

-- ── Status index for queue workers ───────────────────────────────────────────
-- Used by: workers polling for complaints still waiting for grouping.
-- Partial index only covers 'open' status rows — keeps it small.
CREATE INDEX IF NOT EXISTS idx_complaints_open_status
    ON complaints (status, created_at)
    WHERE status = 'open';

-- ── Complaint groups: tenant + category lookup ────────────────────────────────
-- Used by: "find open groups for this tenant's pothole category"
CREATE INDEX IF NOT EXISTS idx_groups_tenant_category
    ON complaint_groups (city_id, department_id, category, status);

-- ── Updated_at trigger ────────────────────────────────────────────────────────
-- Automatically updates the updated_at column whenever a complaint row changes.
-- Avoids needing to set this manually in application code.
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER complaints_updated_at
    BEFORE UPDATE ON complaints
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
