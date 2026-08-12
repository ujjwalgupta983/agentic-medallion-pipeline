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
-- Two JSONB columns, following the landing shape the Snowflake Kafka connector
-- uses: RECORD_METADATA (where this row came from) and RECORD_CONTENT (the row).
--
-- Why not thirteen named TEXT columns, which is the obvious alternative:
--
--   1. The brief asks for "schema-on-read". Named columns are schema-on-WRITE
--      with every type set to TEXT — the schema is still fixed at ingest, just
--      untyped. Keying by name genuinely defers it.
--
--   2. Named columns are POSITIONAL on insert. A source that reorders its
--      header writes `cost` into `sla_hours` for every row and Postgres raises
--      on none of them, because both are TEXT. Defending against that needs a
--      header contract and a drift classifier. Keying by name makes the
--      corruption UNREPRESENTABLE instead of merely guarded — a property that
--      cannot be violated beats one that is checked.
--
--   3. A new column becomes a non-event: a new key, no DDL, no migration, no
--      failed load. Column order stops mattering entirely.
--
-- What this costs, stated honestly: `record_content->>'cost'` is uglier than
-- `cost`. The bronze.tickets view below buys that back for the thirteen known
-- columns, so the ergonomic path survives and you only pay the JSONB syntax for
-- columns that drifted in — which is exactly when you should be paying attention.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.raw_tickets (
    -- Where the row came from: source_file, source_row, ingested_at, run_id,
    -- row_hash, the ORDERED header (see below), field_count, and any drift
    -- observed. run_id names the pipeline run that LANDED the row and is never
    -- rewritten, so a re-run of the same file leaves it pointing at the run that
    -- actually wrote the data rather than the last one to have read the file.
    record_metadata JSONB NOT NULL,

    -- The row itself: column name -> raw string. Nothing cast, nothing trimmed.
    -- '' stays distinct from 'N/A' and from 'NULL' — jsonb returns SQL NULL only
    -- for an ABSENT key, so an empty string reads back as an empty string.
    record_content  JSONB NOT NULL,

    -- Generated rather than written, so the natural key is queryable and
    -- indexable without the ingest path having to keep two copies in step.
    source_file TEXT GENERATED ALWAYS AS (record_metadata ->> 'source_file') STORED,
    source_row  INT  GENERATED ALWAYS AS ((record_metadata ->> 'source_row')::int) STORED,

    -- The NATURAL key. Deliberately not the row hash: with the hash in the key,
    -- a corrected row redelivered at the same line number would INSERT as new
    -- instead of conflicting, silently defeating the drift detection the hash
    -- exists for. ON CONFLICT on this key is what makes a re-run a no-op.
    --
    -- That detection has a consumer: `bronze.ingest` compares the incoming
    -- row_hash against the stored one for every conflicting line, counts the
    -- differences and names them. The row is still not overwritten — this layer
    -- holds what arrived — but a corrected redelivery is reported rather than
    -- dropped in silence, which is the only way a no-op can lose a fact.
    PRIMARY KEY (source_file, source_row)
);

-- NO SECONDARY INDEXES, deliberately.
--
-- There were two — a row_hash index for content-drift detection and a GIN index
-- on record_content for "which rows carry the new column". Both were built on a
-- plausible argument and neither was ever used: pg_stat_user_indexes reported
-- idx_scan = 0 for both, against 143,942 scans on the primary key. Together they
-- were 8.1 MB of an 18 MB table — the GIN index alone was nearly twice the size
-- of the entire silver layer.
--
-- The reason to drop them is not the bytes, which are irrelevant at this size.
-- It is that they were speculative: the questions they answer are asked *after*
-- a drift event, and on 10,280 rows either index rebuilds in seconds at that
-- point. Flip condition: build them when a real query needs one, or past roughly
-- 10M rows where the rebuild stops being free.
DROP INDEX IF EXISTS bronze.idx_raw_tickets_row_hash;
DROP INDEX IF EXISTS bronze.idx_raw_tickets_content;

-- ---------------------------------------------------------------------------
-- The thirteen known columns, projected.
--
-- This view is the contract silver reads. It states what silver REQUIRES, which
-- is a better statement of the contract than a CREATE TABLE listing whatever the
-- file happened to contain. A column that drifts away returns NULL here rather
-- than failing the load — the row is already safely on disk, so the failure (if
-- any) belongs downstream where it can be diagnosed, not at the door.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW bronze.tickets AS
SELECT
    source_file,
    source_row,
    (record_metadata ->> 'ingested_at')::timestamptz AS ingested_at,
    record_metadata ->> 'row_hash'                   AS row_hash,
    record_content  ->> 'ticket_id'                  AS ticket_id,
    record_content  ->> 'created_at'                 AS created_at,
    record_content  ->> 'resolved_at'                AS resolved_at,
    record_content  ->> 'category'                   AS category,
    record_content  ->> 'priority'                   AS priority,
    record_content  ->> 'status'                     AS status,
    record_content  ->> 'building'                   AS building,
    record_content  ->> 'description'                AS description,
    record_content  ->> 'submitted_by'               AS submitted_by,
    record_content  ->> 'assigned_to'                AS assigned_to,
    record_content  ->> 'resolution_notes'           AS resolution_notes,
    record_content  ->> 'cost'                       AS cost,
    record_content  ->> 'sla_hours'                  AS sla_hours,
    -- Last, not next to ingested_at where it belongs, because CREATE OR REPLACE
    -- VIEW can only APPEND columns — putting it in the middle would fail on
    -- every database that already has this view, which is exactly the databases
    -- that matter. Joins to public.pipeline_runs: which run landed this row.
    (record_metadata ->> 'run_id')::bigint           AS run_id
FROM bronze.raw_tickets;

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

-- ---------------------------------------------------------------------------
-- Per-flag counts, one row per (run_id, flag).
--
-- The failure this pipeline exists to catch is a column quietly getting emptier,
-- and rows_out above cannot see it: the rows are all still there, just emptier.
-- transform.py already counts every quality flag on every load and silver.py
-- already renders those counts into pipeline_runs.detail — as a string, where
-- nothing can compare this run against the last one. This table is that string
-- made queryable. `MIN_CREATED_AT_PARSED` in transform.py is the same idea
-- hard-coded for one flag; this generalises it to the whole vocabulary.
--
-- WHY THIS GRAIN — one row per (run_id, flag) — and what was rejected:
--
--   1. A wide table, one column per flag. Eleven columns today, an ALTER every
--      time transform.FLAG_VOCABULARY grows, and a migration on every database
--      that matters (CREATE TABLE IF NOT EXISTS silently skips new columns —
--      see the note above silver.tickets' ALTER for what that costs). Long form
--      makes a new flag a new ROW, which is not a schema change at all.
--
--   2. A JSONB blob on pipeline_runs itself. Cheapest to write and the reason
--      it lost: the run-over-run comparison becomes a jsonb_each over two rows
--      with no key to constrain, no CHECK to enforce, and no way for the
--      database to refuse a count larger than the load it came from. It also
--      puts silver-specific columns on a table every stage writes.
--
--   3. Long form here, keyed (run_id, flag). "This flag over the last N runs"
--      is a WHERE and an ORDER BY, the delta is a join on `flag`, and the
--      primary key makes a double-write impossible rather than unlikely.
--
-- ZERO COUNTS ARE WRITTEN, NOT OMITTED, and this is the load-bearing decision.
-- If only non-zero flags were stored, a flag going 0 -> 500 would be
-- indistinguishable from a flag the vocabulary just gained, and a flag going
-- 500 -> 0 would vanish as a missing row rather than register as the largest
-- possible move. Writing the whole vocabulary every run means an ABSENT row can
-- only mean one thing — the vocabulary did not contain that flag at that time —
-- so the alarm in silver.py can say "new rule shipped" and "the data changed"
-- as separate sentences. The cost is 11 rows per run instead of ~11; at one run
-- a night that is 4,015 rows a year, which is not a number worth optimising.
--
-- rows_total rides on every row rather than being joined from pipeline_runs.
-- Two reasons, one practical and one on principle: the practical one is that
-- pipeline_runs.rows_out is still NULL when these rows are written (run_stage
-- fills it when the stage ENDS), so the join would silently yield NULL; the
-- principled one is the house rule from sql/gold.sql — no count ships without
-- the population it was counted over on the same row. The alarm compares SHARES
-- of the load, and a share needs its denominator to be a fact, not a lookup.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.pipeline_run_flags (
    -- ON DELETE CASCADE, unlike silver.tickets.run_id which deliberately does
    -- not cascade. The difference is what the row IS: a silver ticket is a fact
    -- about the world whose lineage must not be orphaned, so deleting its run
    -- must fail. These rows are a fact about the RUN and mean nothing without
    -- it, so a retention job that prunes pipeline_runs should not have to know
    -- this table exists in order to succeed.
    run_id       BIGINT  NOT NULL REFERENCES public.pipeline_runs (run_id) ON DELETE CASCADE,

    -- Not a foreign key to a flag dimension, and not a CHECK against the eleven
    -- names either. The vocabulary is transform.FLAG_VOCABULARY, which is
    -- asserted on every `add` in Python and re-asserted against the loaded table
    -- by tests/test_silver.py; encoding it here as well would mean a DDL
    -- migration every time a rule is added, in exchange for catching a writer
    -- that does not exist. This is history, and history must be able to hold a
    -- flag name that has since been retired.
    flag         TEXT    NOT NULL,

    rows_flagged INTEGER NOT NULL CHECK (rows_flagged >= 0),

    -- The denominator: rows the load wrote, i.e. the population rows_flagged was
    -- counted over. Repeated on every row of the run on purpose (see above).
    rows_total   INTEGER NOT NULL CHECK (rows_total >= 0),

    -- A count cannot exceed the load it was counted over. Enforced rather than
    -- assumed because the two numbers arrive from different places — the flag
    -- count from the transformed frame, the total from a COUNT(*) on the table
    -- — and a mismatch between them is precisely the grain bug the silver load
    -- rolls back for, showing up one layer over.
    CONSTRAINT rows_flagged_within_total CHECK (rows_flagged <= rows_total),

    PRIMARY KEY (run_id, flag)
);

-- NO SECONDARY INDEX, deliberately, and for once the reasoning is not about
-- size. The only query that reads this table is "the previous successful run's
-- counts", which resolves a single run_id from pipeline_runs and then hits this
-- table on the primary key's leading column. A `(flag, run_id)` index would
-- serve "this flag over time", which is a human at a psql prompt on a few
-- thousand rows. Flip condition: build it when a dashboard polls per-flag
-- history on a schedule, or past roughly 1M rows (~250 years of nightly runs).
