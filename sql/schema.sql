-- Schema for the medallion pipeline. Idempotent: safe to apply on every run.
--
-- Layers are Postgres SCHEMAS rather than table prefixes for one concrete reason:
-- GRANTs are per-schema, so `GRANT USAGE ON SCHEMA gold` hands an analyst the
-- business tables and makes the messy layers physically unreadable.

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ---------------------------------------------------------------------------
-- BRONZE — what arrived.
--
-- Every source column is TEXT. This is not laziness, it is required: `cost`
-- contains 'TBD' and 'N/A', `sla_hours` contains 'N/A'. Typing here would
-- reject rows, and the brief forbids data loss.
--
-- Nothing is cast, trimmed, or normalised. '' stays distinct from 'N/A' and
-- from 'NULL' — three separate cleaning policies downstream depend on telling
-- those apart, and a reader that collapses them destroys that information
-- before anyone can see it.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.raw_tickets (
    -- Lineage, stamped at landing.
    source_file      TEXT        NOT NULL,
    source_row       INTEGER     NOT NULL,   -- 1-based line number, excluding the header
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    row_hash         TEXT        NOT NULL,   -- sha256 over the 13 raw values

    -- The 13 source columns, verbatim.
    ticket_id        TEXT,
    created_at       TEXT,
    resolved_at      TEXT,
    category         TEXT,
    priority         TEXT,
    status           TEXT,
    building         TEXT,
    description      TEXT,
    submitted_by     TEXT,
    assigned_to      TEXT,
    resolution_notes TEXT,
    cost             TEXT,
    sla_hours        TEXT,

    -- The NATURAL key. Deliberately not the row hash: if the hash were part of
    -- the key, a corrected row redelivered at the same line number would INSERT
    -- as new instead of conflicting — silently defeating the drift detection
    -- the hash exists for, and breaking the grain invariant.
    PRIMARY KEY (source_file, source_row)
);

-- NON-unique on purpose. The hash is a content-drift detector, not a key:
-- a future file could legitimately contain two byte-identical rows.
CREATE INDEX IF NOT EXISTS idx_raw_tickets_row_hash
    ON bronze.raw_tickets (row_hash);

-- ---------------------------------------------------------------------------
-- META — facts about the pipeline, kept in `public` and outside the medallion
-- so nobody accidentally joins run telemetry into a business query.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.pipeline_runs (
    run_id      BIGSERIAL   PRIMARY KEY,
    stage       TEXT        NOT NULL,
    status      TEXT        NOT NULL CHECK (status IN ('running', 'ok', 'failed')),
    rows_in     INTEGER,
    rows_out    INTEGER,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    detail      TEXT
);
