-- Pre-aggregated event rollups, partitioned by time.
--
-- PARTITIONING RATIONALE
-- Analytics data is written to the recent partition, queried mostly over recent partitions, and
-- deleted wholesale once it ages out. Declarative range partitioning on window_start gives:
--   1. Partition pruning -- a query for "today" scans one partition instead of the whole table.
--   2. Smaller, hotter indexes -- each partition has its own, so the working set stays in cache.
--   3. O(1) retention -- DROP TABLE on an old partition is instant and reclaims space immediately,
--      whereas DELETE FROM ... WHERE window_start < x writes a tombstone per row, bloats the table,
--      and then needs a VACUUM that competes with live traffic.
-- Point 3 alone justifies partitioning: retention on a large unpartitioned table is genuinely
-- painful, and it is a problem that only appears once you already have too much data to fix easily.

CREATE TABLE event_rollup (
    tenant_id       VARCHAR(64)  NOT NULL,
    event_type      VARCHAR(64)  NOT NULL,
    window_start    TIMESTAMPTZ  NOT NULL,
    window_end      TIMESTAMPTZ  NOT NULL,
    dimensions      JSONB        NOT NULL DEFAULT '{}'::jsonb,

    -- Generated hash of the dimensions, used as the conflict target.
    --
    -- A UNIQUE index cannot be built on a jsonb column directly, and comparing full JSON documents
    -- for equality would be both slow and dependent on key ordering. Hashing the canonical text
    -- gives a fixed-width, index-friendly identity for a dimension combination. STORED (not
    -- VIRTUAL) because it is read on every upsert and must be indexable.
    dimensions_hash TEXT GENERATED ALWAYS AS (md5(dimensions::text)) STORED,

    event_count     BIGINT           NOT NULL DEFAULT 0,
    value_sum       DOUBLE PRECISION NOT NULL DEFAULT 0,
    value_min       DOUBLE PRECISION NOT NULL DEFAULT 0,
    value_max       DOUBLE PRECISION NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ      NOT NULL DEFAULT now(),

    -- The partition key MUST be part of every unique constraint: Postgres cannot enforce uniqueness
    -- across partitions without it, because each partition owns its own index.
    PRIMARY KEY (tenant_id, event_type, window_start, dimensions_hash)
) PARTITION BY RANGE (window_start);

-- A DEFAULT partition catches rows outside every declared range. Without it an insert for an
-- unprovisioned date fails outright -- meaning a missed maintenance job would turn into an ingest
-- outage rather than a warning. Rows landing here are a signal that partition creation is behind.
CREATE TABLE event_rollup_default PARTITION OF event_rollup DEFAULT;

-- Explicit monthly partitions. In production these would be created ahead of time by a scheduled
-- job (or pg_partman); they are declared here so the behaviour is visible and testable.
CREATE TABLE event_rollup_2026_01 PARTITION OF event_rollup
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE event_rollup_2026_02 PARTITION OF event_rollup
    FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
CREATE TABLE event_rollup_2026_03 PARTITION OF event_rollup
    FOR VALUES FROM ('2026-03-01') TO ('2026-04-01');

-- The dashboard access pattern: one tenant, one event type, a time range, newest first.
-- Column order matches equality-then-range, which is what lets the index satisfy the whole
-- predicate rather than only its prefix.
CREATE INDEX idx_rollup_query ON event_rollup (tenant_id, event_type, window_start DESC);

-- GIN over jsonb supports containment queries such as
--   WHERE dimensions @> '{"country":"US"}'
-- without needing a separate column per dimension, which keeps the schema stable as new dimensions
-- appear. The trade is a larger, slower-to-update index -- acceptable because writes here are
-- batched rollups, not per-event.
CREATE INDEX idx_rollup_dimensions ON event_rollup USING GIN (dimensions);
