-- AGENT TELEMETRY — what the agents cost. Idempotent: safe to apply on every run.
--
-- In `public`, not in a medallion schema, for the reason sql/schema.sql already
-- gives for public.pipeline_runs: run telemetry must not be joinable into a
-- business query by accident. An analyst granted USAGE on `gold` cannot reach
-- this table at all, which is the point — "how many tokens did the agent burn"
-- and "what did the building spend on pest control" must never end up in the
-- same SELECT because both happened to have a `cost` column.
--
-- Shipped as its own file rather than appended to schema.sql for the same reason
-- silver.sql and gold.sql are separate: each layer's DDL is applied, reviewed and
-- reasoned about on its own, and src/pipeline/agents/telemetry.py applies this
-- one through its own AGENT_RUNS_SCHEMA_FILE constant the way silver.py and
-- gold.py apply theirs.
--
-- NO FOREIGN KEY to public.pipeline_runs, deliberately. The agents do not run
-- inside `python -m pipeline.run` — they are separate entry points (`make
-- agents`, `make eval`) that need an API key the pipeline never touches. A run_id
-- column here would be NULL on every row that exists, which is a column that
-- states nothing. Flip condition: the day the orchestrator calls an agent, add
-- `run_id BIGINT REFERENCES public.pipeline_runs (run_id)` and thread it through
-- the same way silver.tickets.run_id is.

-- ---------------------------------------------------------------------------
-- WHY THERE IS NO COST COLUMN IN CURRENCY.
--
-- Three reasons, in order of weight:
--
--   1. No price is committed anywhere in this repository. `grep -rniE
--      'usd|price|pricing|per (million|1m|mtok)' --include='*.py' --include='*.sql'
--      --include='*.md' --include='*.toml' .` returns nothing about model pricing
--      — every hit is the tickets' own cost_usd column. A rate written here would
--      be a number invented at the keyboard, and a fabricated rate multiplied by
--      a measured token count produces a spend figure that looks sourced.
--
--   2. The model every committed artefact names is
--      `google/gemma-4-26b-a4b-it:free`. The currency cost of all three runs is
--      genuinely $0.00 — README.md says exactly that for both agents. Storing a
--      computed 0.00 would then be indistinguishable from "we do not know the
--      price", which is precisely the absent-versus-zero confusion the bronze
--      schema comments spend a page refusing to tolerate.
--
--   3. A rate stored per row freezes at load time. Prices change and are
--      renegotiated; a rate applied at RENDER time can be restated over history
--      with one flag, and the stored row stays the thing that was actually
--      measured. Tokens are the durable unit, dollars are a view over them.
--
-- So the table stores tokens and seconds, and `telemetry.py --price-in/--price-out
-- --price-source` will render a dollar column when a caller supplies a rate AND
-- says where the rate came from. All three flags or none: a price without a
-- source is the thing this comment exists to prevent.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS public.agent_runs (
    agent_run_id      BIGSERIAL   PRIMARY KEY,

    -- WHICH AGENT. The prompt file's name (`classify_categories`,
    -- `propose_quality_rules`), not the Python module's, because the prompt is
    -- what varies between runs and what a cost question is usually about. For an
    -- evaluation row this is the agent whose prompt was exercised, so a variant's
    -- tokens land under the agent it is a variant OF and the two are comparable.
    agent             TEXT        NOT NULL,

    -- NULLable because absent must stay absent: an artefact that did not record
    -- the model gets SQL NULL, never ''. Nothing here is defaulted.
    model             TEXT,

    -- NULL is a real outcome and already happens: agent_output/classification_run.json
    -- was written before categories.py started recording prompt_version, so the
    -- committed artefact has no such key. Storing 0 would claim "prompt v0 ran".
    prompt_version    INTEGER,

    -- Three orthogonal facts about a run, kept in three columns rather than
    -- collapsed into one status, because they vary independently:
    --
    --   run_kind  did this run do work, or score work? A production run mapped
    --             real labels; an evaluation run scored a prompt against the
    --             frozen seed. Summing them together answers neither question.
    --   variant   which prompt variant an evaluation scored. Meaningless for a
    --             production run, hence the CHECK below rather than a '' default.
    --   billable  were these tokens actually spent on THIS run? An evaluation
    --             replayed from a cassette reports the tokens of the call it is
    --             replaying — the same 921/770 as the production run — and adding
    --             them to a spend total double-counts one payment. `make
    --             eval-live` is an evaluation that IS billable, and a production
    --             run replayed from a tape would not be, so this cannot be
    --             derived from run_kind.
    run_kind          TEXT        NOT NULL CHECK (run_kind IN ('production', 'evaluation')),
    variant           TEXT,
    billable          BOOLEAN     NOT NULL,

    -- The measurement. NULLable throughout, and the CHECKs are NULL-permissive in
    -- the same way silver's are: "we could not establish this" is a legitimate
    -- outcome, "negative tokens" is not.
    prompt_tokens     INTEGER     CHECK (prompt_tokens >= 0),
    completion_tokens INTEGER     CHECK (completion_tokens >= 0),

    -- Generated rather than written so it cannot disagree with its two operands,
    -- and so the NULL propagates: a run that recorded only prompt_tokens has an
    -- unknown total, not a total equal to its prompt half. That is the whole
    -- absent-versus-zero rule expressed as arithmetic.
    total_tokens      INTEGER     GENERATED ALWAYS AS (prompt_tokens + completion_tokens) STORED,

    -- Wall clock for the call. NUMERIC not DOUBLE PRECISION: these are summed in
    -- the view below and binary floating point makes a sum depend on row order.
    seconds           NUMERIC(10, 3) CHECK (seconds >= 0),

    -- WHEN IT RAN — read as an UPPER BOUND. No committed artefact records a
    -- timestamp of its own, so this is when git first saw the file that reported
    -- the run. NULL when git cannot vouch for the bytes; see the loader.
    --
    -- A `ran_at_source` column used to sit here holding the constant
    -- 'git-commit'. A column with one legal value carries no information, so it
    -- was deleted (and the ALTER below removes it from databases that have it).
    -- Add it back the day an artefact stamps its own finished-at time and the
    -- two sources can disagree.
    ran_at            TIMESTAMPTZ,

    -- When the LOADER saw it. Deliberately never substituted for ran_at: a
    -- coalesce(ran_at, loaded_at) would bucket every historic run into the month
    -- someone happened to run the loader, and the monthly report would be a
    -- fiction that never looks wrong.
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- PROVENANCE, and the natural key.
    --
    -- source_artefact  repo-relative path of the JSON the numbers came from
    -- record_locator   where inside it — '$' for a whole-file artefact,
    --                  '$.variants[baseline].repeats[0]' for one eval repeat.
    --                  Named by VARIANT, not by array index, so inserting a new
    --                  variant at the front of the file does not renumber every
    --                  row that already loaded.
    -- record_sha256    sha256 over the canonical JSON of the extracted RECORD —
    --                  agent, model, prompt_version, kind, variant, billable,
    --                  the two token counts, seconds and detail. Not over the
    --                  file's bytes, which is the important difference:
    --                  reindenting an artefact, reordering its keys or appending
    --                  an unrelated field does not mint a phantom run, while
    --                  changing any number that this table reports does.
    source_artefact   TEXT        NOT NULL,
    record_locator    TEXT        NOT NULL,
    record_sha256     TEXT        NOT NULL,

    -- The run-shaped leftovers worth keeping: labels_total and agent_share for a
    -- classification run, accuracy and coverage for an eval repeat. Curated, not
    -- the whole document — dq_rules.json is 4.5 KB of proposed rules and those
    -- belong in the artefact a human reads, not in a telemetry row.
    detail            JSONB,

    CONSTRAINT agent_runs_variant_iff_evaluation
        CHECK ((variant IS NULL) = (run_kind = 'production')),

    -- A timestamp with no stated provenance is the failure mode this table is
    -- most likely to grow into. Made unrepresentable rather than merely
    -- discouraged, the way silver makes "resolved before it was created" so.

    -- THE NATURAL KEY, and the whole of the idempotency story.
    --
    -- Identity of an agent run = the numbers it reported (record_sha256), scoped
    -- to the artefact and the position that reported them.
    --
    -- Why not a surrogate id from the artefact: there isn't one. None of the
    -- three files carries a run id, a uuid or a timestamp — there is nothing to
    -- key on but the content.
    --
    -- Why the hash is in the key and not merely a column: the artefacts are
    -- regenerated in place. `make agents` overwrites classification_run.json.
    -- With (path, locator) alone as the key, a re-run with new token counts would
    -- CONFLICT with the previous run and be discarded — the table would hold only
    -- the first run of each file forever, which is the exact opposite of a cost
    -- history. With the hash in the key it inserts as the new row it is.
    --
    -- Why path and locator are in the key and not the hash alone: an offline
    -- `evaluate --repeats 3` replays one recorded call three times and produces
    -- three byte-identical repeats. They are three records in the file, `runs`
    -- should say 3, and only the locator distinguishes them.
    --
    -- What this key CANNOT do, stated rather than discovered later: two genuinely
    -- distinct runs that reported identical numbers — same model, same prompt
    -- version, same tokens, same seconds to the centisecond — collapse to one
    -- row. For a live call that is vanishingly unlikely (`seconds` alone is a
    -- measured float). For a cassette replay it is CERTAIN, and it is also the
    -- right answer: replaying a tape twice did not cost anything twice.
    CONSTRAINT agent_runs_natural_key
        UNIQUE (source_artefact, record_locator, record_sha256)
);

-- ---------------------------------------------------------------------------
-- "What have the agents cost this month" — the review's question, as a view.
--
-- NO METRIC WITHOUT ITS COVERAGE, so this view ships four count columns beside
-- the four sums. `sum(prompt_tokens) FILTER (WHERE billable)` skips NULL operands
-- in silence: a month in which four of five runs forgot to record their tokens
-- returns a confident-looking total over one run. `billable_runs` and
-- `billable_runs_counted` are the denominator and the numerator of that sum's
-- coverage, and the caller can see the gap.
--
-- Every sum is over BILLABLE runs only. `replayed_runs` is published beside them
-- so the excluded population is visible rather than quietly dropped — a reader
-- who sees runs=2, billable_runs=1 knows to ask, where a reader who only sees
-- billable totals never learns the replay existed.
--
-- month is NULL for runs whose ran_at could not be established. That bucket is
-- not an error and not a zero; it is the runs this
-- view cannot attribute to a month, and it is grouped and displayed rather than
-- filtered out, because a cost report that silently omits what it cannot date is
-- worse than one that admits to a gap.
--
-- A plain view, not materialised, for gold.sql's reason: this table has 3 rows
-- and the aggregate is free. Flip condition is the same one — a materialised view
-- becomes worth its staleness somewhere past a million rows.
-- ---------------------------------------------------------------------------
-- `ran_at_source` was removed after it shipped. CREATE TABLE IF NOT EXISTS skips
-- the WHOLE statement on a database that already has the table, so a column
-- deleted from the definition above survives on every existing database and
-- nowhere else -- the same trap silver.run_id documents from the other
-- direction. The constraint goes first: it references the column.
ALTER TABLE public.agent_runs DROP CONSTRAINT IF EXISTS agent_runs_time_has_provenance;
ALTER TABLE public.agent_runs DROP COLUMN IF EXISTS ran_at_source;

CREATE OR REPLACE VIEW public.agent_cost_by_month AS
SELECT
    date_trunc('month', ran_at)::date                   AS month,
    agent,
    count(*)                                            AS runs,
    count(*) FILTER (WHERE billable)                    AS billable_runs,
    count(*) FILTER (WHERE NOT billable)                AS replayed_runs,
    count(*) FILTER (
        WHERE billable AND prompt_tokens IS NOT NULL AND completion_tokens IS NOT NULL
    )                                                   AS billable_runs_counted,
    sum(prompt_tokens)     FILTER (WHERE billable)      AS prompt_tokens,
    sum(completion_tokens) FILTER (WHERE billable)      AS completion_tokens,
    sum(total_tokens)      FILTER (WHERE billable)      AS total_tokens,
    sum(seconds)           FILTER (WHERE billable)      AS seconds
FROM public.agent_runs
GROUP BY 1, 2;
