-- BRONZE METADATA — what arrived, described. Idempotent: safe to apply on every run.
--
-- Kept in its own file rather than appended to schema.sql for the same reason
-- silver.sql is: the layers are applied, reviewed and reasoned about
-- independently. Applied AFTER schema.sql, which is where public.pipeline_runs
-- lives — the run_id foreign key below is the one dependency between the two.
--
-- WHAT THIS TABLE IS FOR. bronze.raw_tickets lands rows as JSONB keyed by column
-- NAME, which makes a new column a non-event: no DDL, no migration, no failed
-- load. That is only half of the promise. A column that lands unnoticed is a
-- column nobody classified, and "nobody classified it" is how a person's name
-- ends up in a prompt, an export, or a dashboard. This table is the other half:
-- every column of every delivery arrives with a type, a PII hint and a
-- sensitivity, derived from the value SHAPES rather than from a list somebody
-- remembered to update.
--
-- NO SOURCE VALUE IS STORED HERE, and that is a property rather than an
-- accident: the tagger records shapes, counts and hashes, never values. So this
-- table can be granted to people who may not read bronze — which is most of the
-- reason to have a metadata layer at all.

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.column_tags (
    -- THE GRAIN IS (delivery, column), not (column). A column's shapes are a
    -- property of the FILE that carried it: the same `cost` column can arrive
    -- clean in one delivery and 36% sentinel in the next, and collapsing to one
    -- row per column name would let the second delivery overwrite the evidence
    -- for the first. Per-file rows make drift a diff instead of a memory.
    source_file TEXT NOT NULL,
    column_name TEXT NOT NULL,

    -- The dominant shape family, or 'mixed' when no family reaches the majority
    -- threshold. Deliberately a SHAPE vocabulary rather than a semantic one:
    -- 'name_like' means "two to four capitalised words", which is what the
    -- evidence supports, and is true of 'Nancy White' and of 'Warehouse South'
    -- alike. Claiming 'person_name' would assert something the shapes cannot.
    inferred_type TEXT NOT NULL CHECK (inferred_type IN (
        'empty', 'numeric', 'temporal', 'identifier', 'word',
        'name_like', 'free_text', 'mixed'
    )),

    -- NULLABLE, and the nullability is the design, exactly as in silver.tickets:
    -- NULL means "could not establish", which is a different fact from FALSE.
    -- A column whose shapes are unclassifiable ('mixed') or absent ('empty')
    -- gets NULL, so a consumer writing `WHERE NOT pii_hint` gets neither it nor
    -- a false reassurance — three-valued logic makes "unknown" representable and
    -- "wrong" unrepresentable. `assigned_to` is exactly that case: eight vendor
    -- labels, one of which is a person's first name.
    pii_hint BOOLEAN,

    -- WHY it must be withheld, which the boolean cannot say. 'restricted' is a
    -- column that identifies a person; 'confidential' is free text, which is
    -- unbounded and may contain anything; the remedies differ (redaction vs.
    -- review), so the reasons are kept apart. 'public' is representable and
    -- unused — nothing in a support-ticket table has earned it.
    sensitivity TEXT NOT NULL CHECK (
        sensitivity IN ('public', 'internal', 'confidential', 'restricted')
    ),

    -- Rows of this delivery that CARRIED this key. Not the file's row count: a
    -- key absent from a row is absent, and jsonb can say so, so the denominator
    -- states what was actually observed.
    rows_seen INTEGER NOT NULL CHECK (rows_seen >= 0),

    -- Distinct values, counted over hashes and bounded (see BoundedCounter).
    -- ESTIMATE is in the name because it can saturate; the companion flag says
    -- when it has, so a reader never has to guess whether 20000 means 20,000 or
    -- "at least 20,000". Measured on the delivered file: the widest column is
    -- ticket_id at 10,261 distinct, so nothing saturates today.
    distinct_estimate INTEGER NOT NULL CHECK (distinct_estimate >= 0),
    distinct_is_lower_bound BOOLEAN NOT NULL DEFAULT FALSE,

    -- The share of non-blank values that supports the tag. Mirrors `confidence`
    -- in seeds/category_map.csv so both artefacts can be reviewed the same way:
    -- sort by it, and the weakest claims come first.
    confidence NUMERIC(5, 4) CHECK (confidence >= 0 AND confidence <= 1),

    -- The sentence a human reads before overriding the tag, carrying the numbers
    -- the decision was made on. Mirrors `reason` in seeds/category_map.csv.
    evidence TEXT NOT NULL,

    -- THE PROVENANCE COLUMN, mirroring `decided_by` in seeds/category_map.csv,
    -- which is the mechanism in this project that has best survived contact with
    -- review. 'shape_rule' is everything derived here. 'model' and 'human' are
    -- representable and unwritten today: nothing calls a model at landing (the
    -- pipeline holds no API key, by design), and the human override channel
    -- needs a review workflow that does not exist yet. They are in the CHECK
    -- rather than waiting for a migration because the first human correction —
    -- assigned_to, on the evidence below — is already known to be needed.
    tagged_by TEXT NOT NULL CHECK (tagged_by IN ('shape_rule', 'model', 'human')),

    -- When this tag was ASSIGNED, not when the pipeline last ran. A re-run that
    -- derives an identical tag leaves this alone (see the ON CONFLICT ... WHERE
    -- in column_tags.py), so an old timestamp means "this column has been stable
    -- since then" — which is the question worth answering. `now()` on every run
    -- would restate what public.pipeline_runs already records.
    tagged_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- The run that assigned the tag, matching bronze's "the run that LANDED this
    -- row" rather than "the last run to have looked". The FK makes it a key: a
    -- run row cannot be deleted out from under the tags that cite it.
    run_id BIGINT REFERENCES public.pipeline_runs (run_id),

    -- One tag per column per delivery. This is what makes the stage idempotent:
    -- the writer upserts on this key, so a second run cannot duplicate a row and
    -- does not need the table truncated first.
    PRIMARY KEY (source_file, column_name)
);

-- NO SECONDARY INDEX, deliberately. The obvious one is on pii_hint — "show me
-- every sensitive column" — but this table holds one row per column per
-- delivery: 13 rows today, and a few thousand after years of daily files with
-- drift. A sequential scan of that is faster than the index it would need.
-- Flip condition: when column_tags is joined to per-column ROW counts, or when
-- deliveries are per-hour rather than per-day and the table reaches millions.
