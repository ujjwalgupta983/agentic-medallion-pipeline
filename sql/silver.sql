-- SILVER — what it means. Idempotent: safe to apply on every run.
--
-- Kept in its own file rather than appended to schema.sql so the layers can be
-- applied, reviewed and reasoned about independently. Applied AFTER schema.sql,
-- which is where public.pipeline_runs lives — the run_id foreign key below is
-- the one dependency between the two files.
--
-- The CHECK constraints below are the validation layer, deliberately. Validation
-- that lives in Python is validation somebody can forget to call: a new loader,
-- a backfill script, or a hand-written INSERT during an incident all bypass it.
-- A CHECK is enforced by the database against every writer, forever, including
-- the ones that do not exist yet. The cleaning rules in transform.py and these
-- constraints state the same facts twice on purpose — Python explains and
-- repairs, Postgres refuses.
--
-- Every CHECK here is NULL-permissive, which is the whole design. NULL means
-- "we could not establish this", and that is a legitimate outcome for every
-- nullable column below. SQL three-valued logic passes NULL through a CHECK
-- unchallenged, so "unknown" is representable and "wrong" is not.

CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.tickets (
    -- Lineage. This pair is the key back to bronze.raw_tickets and therefore to
    -- the exact line of the exact file every value below came from.
    source_file      TEXT        NOT NULL,
    source_row       INTEGER     NOT NULL,
    transformed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- WHICH RUN wrote this row. transformed_at cannot answer that: this is a
    -- full-refresh table, so `DEFAULT now()` gives all 10,280 rows one
    -- timestamp, which identifies a time and not a run. With the id, lineage
    -- reads end to end — gold view -> silver row -> run_id -> pipeline_runs ->
    -- bronze row (source_file, source_row) -> the exact line of the exact file.
    --
    -- NULLable, because it must be: the column is added to existing databases by
    -- the ALTER below and the rows already there predate it. The next load fills
    -- every row, so NULL means "written before lineage was threaded through",
    -- which is a fact worth being able to state.
    --
    -- The FK is what makes the id a key rather than a number: a run row cannot
    -- be deleted out from under the rows that cite it.
    run_id           BIGINT      REFERENCES public.pipeline_runs (run_id),

    -- NULLable: 22 rows carry a sentinel id ('N/A', 'NULL', ''). They are real
    -- tickets with a broken key, so the id is nulled and the row is kept. The
    -- ticket_id is emphatically NOT the primary key for this reason.
    ticket_id        TEXT,

    -- TIMESTAMP, not TIMESTAMPTZ. The source carries no timezone information
    -- anywhere; typing these as TIMESTAMPTZ would make Postgres apply the
    -- session zone and record a specific instant we cannot actually justify.
    created_at       TIMESTAMP,
    resolved_at      TIMESTAMP,

    -- NULL when either timestamp is missing OR when resolved_at precedes
    -- created_at. The CHECK makes the second case unrepresentable rather than
    -- merely unlikely: no row can ever claim it was resolved before it existed.
    resolution_hours NUMERIC(12, 4),

    category         TEXT,
    priority         TEXT,

    -- BOTH readings of resolution state, side by side, on purpose.
    -- `status` is the raw source field. `is_resolved` is derived from
    -- resolution_notes. They disagree on 4,505 rows (43.8%) and that
    -- disagreement is a headline finding, not a defect to be resolved here.
    -- Silver records both; gold publishes the delta.
    status           TEXT,
    is_resolved      BOOLEAN,     -- NULL = no note, i.e. genuinely unknown

    building         TEXT        NOT NULL,   -- junk canonicalised to 'UNKNOWN'
    description      TEXT,
    submitted_by     TEXT,
    assigned_to      TEXT,

    cost_usd         NUMERIC(12, 2),
    sla_hours        SMALLINT,

    -- NULLable BOOLEAN, and the nullability is the point: "no SLA was set" and
    -- "the SLA was breached" are different facts. 557 tickets carry the 999
    -- no-SLA code; scoring them as met would invent 557 successes and scoring
    -- them as missed would invent 557 failures.
    sla_met          BOOLEAN,

    -- Test/QA leakage stays here, fully typed, and is excluded in GOLD. Marking
    -- rather than deleting keeps the exclusion a visible line of business logic
    -- instead of 21 rows that silently never existed.
    is_test_row      BOOLEAN     NOT NULL DEFAULT FALSE,

    -- Comma-joined, from the closed vocabulary in transform.FLAG_VOCABULARY.
    -- '' means clean. NOT NULL so "no flags" is one value, not two.
    quality_flags    TEXT        NOT NULL DEFAULT '',

    -- The ticket number a duplicate claim points at. Parsed and recorded only;
    -- nothing is merged on it. The claim is unverified by construction.
    dup_claim_target INTEGER,

    -- The natural key, matching bronze exactly. Guarantees the grain: silver
    -- physically cannot hold two rows for one source line, so a join fan-out in
    -- the transform fails here as a constraint violation instead of quietly
    -- inflating every downstream aggregate.
    PRIMARY KEY (source_file, source_row),

    -- The real SLA domain. 999 ('no SLA applies'), 0 (unset) and -1 (error)
    -- are codes, not durations, and admitting them moves the column mean from
    -- 31.2 hours to 104.0 while scoring 557 tickets as trivially compliant.
    CONSTRAINT sla_hours_in_domain
        CHECK (sla_hours IN (4, 8, 24, 48, 72)),

    -- Negative cost is impossible in this dataset — there is no refund or
    -- credit column for it to mean. 195 rows carry -1 or -999 as sentinels.
    -- Zero is NOT excluded: 295 rows cost nothing, which is surprising rather
    -- than impossible, and demotion requires impossibility.
    CONSTRAINT cost_usd_non_negative
        CHECK (cost_usd >= 0),

    -- Five canonical levels from 22 source spellings.
    CONSTRAINT priority_canonical
        CHECK (priority IN ('CRITICAL', 'HIGH', 'MEDIUM', 'NORMAL', 'LOW')),

    -- A ticket cannot be resolved before it was created. 1,866 rows invert;
    -- they keep both timestamps, null this column, and carry the
    -- 'negative_duration' flag. The timestamps are NOT swapped to fix the sign.
    CONSTRAINT resolution_hours_non_negative
        CHECK (resolution_hours >= 0),

    -- The row is either clean ('') or carries flags. Guards against a NULL
    -- sneaking in from a writer that does not use the transform.
    CONSTRAINT quality_flags_not_null
        CHECK (quality_flags IS NOT NULL)
);

-- CREATE TABLE IF NOT EXISTS does NOT reconcile an existing table with the
-- definition above — on any database that already holds silver.tickets the whole
-- statement is skipped, column and all. So the one column added after this table
-- first shipped needs its own idempotent migration, or it would exist on a fresh
-- database and be silently missing on every database that matters.
--
-- Column ORDER therefore differs between a fresh load and a migrated one
-- (ALTER appends). Nothing reads silver positionally — the loader names its
-- columns and so does gold — so the two are interchangeable.
ALTER TABLE silver.tickets
    ADD COLUMN IF NOT EXISTS run_id BIGINT REFERENCES public.pipeline_runs (run_id);

-- NO INDEX ON run_id, deliberately. This is a full-refresh table: every row
-- carries the SAME run_id, so an index would be 10,280 entries pointing at the
-- whole table and the planner would ignore it. "Which rows did that run touch"
-- is answered by the id existing, not by an index on it. Flip condition: when
-- silver becomes an incremental load and one table holds many runs.

-- Analytical access paths. The flags index is a trigram-free prefix compromise:
-- `quality_flags LIKE '%negative_duration%'` cannot use a btree, so the common
-- filter is "clean rows only", which the partial index below serves exactly.
CREATE INDEX IF NOT EXISTS idx_silver_tickets_created_at
    ON silver.tickets (created_at);

CREATE INDEX IF NOT EXISTS idx_silver_tickets_clean
    ON silver.tickets (created_at)
    WHERE quality_flags = '' AND is_test_row = FALSE;

-- Gold reads this constantly: every business aggregate excludes test rows.
CREATE INDEX IF NOT EXISTS idx_silver_tickets_business
    ON silver.tickets (category, priority)
    WHERE is_test_row = FALSE;
