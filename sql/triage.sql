-- public.triage_verdicts — what the triage agent concluded, and how it got there.
--
-- Kept in `public` beside pipeline_runs for the reason schema.sql already gives:
-- this is telemetry about the pipeline, not a business fact, and it must not be
-- joinable into a business query by accident.
--
-- THIS IS THE AGENT'S MEMORY. A single-shot call sees one drift report. An agent
-- that can read this table sees every drift it has explained before, so "the same
-- cause as run 1,187" is available to it — which is the only thing here that a
-- prompt cannot be rewritten to achieve.
--
-- IT IS ALSO THE ONLY TABLE THE AGENT MAY WRITE. It never touches bronze, silver
-- or gold, and tests/test_triage.py asserts that by grepping the module for writes
-- to those schemas. The reason is the measurement in the README: of the twelve
-- rules the data-quality agent proposed, TWO were wrong, and one of them would
-- have left -1 live in a column that gets SUMmed. A 17% harmful-proposal rate is
-- fine for a proposal and unacceptable for a mutation, so this agent proposes and
-- a human applies — the same seam agent_output/dq_rules.json already uses.

CREATE TABLE IF NOT EXISTS public.triage_verdicts (
    verdict_id     BIGSERIAL   PRIMARY KEY,

    -- The run whose drift was investigated, and the flag that moved. FK so a
    -- verdict cannot outlive the run it describes.
    run_id         BIGINT      NOT NULL REFERENCES public.pipeline_runs (run_id)
                               ON DELETE CASCADE,
    flag           TEXT        NOT NULL,

    -- explained  — a cause was named AND checked against the data
    -- unexplained — the agent looked and could not say. A legitimate answer, and
    --               the reason there is no third state pretending otherwise: an
    --               agent that must always produce a cause will invent one.
    -- refused     — the reply violated the schema and was dropped
    outcome        TEXT        NOT NULL CHECK (outcome IN ('explained', 'unexplained', 'refused')),

    cause          TEXT,       -- one sentence, NULL unless outcome = 'explained'
    evidence       TEXT,       -- the tool output the cause rests on
    proposed_patch TEXT,       -- a diff a human may apply. NEVER applied here.

    -- How it got there. Recorded because "the agent was useful" is a claim and
    -- these are the numbers that test it: an agent that always burns every step
    -- and never names a cause is measurably not earning its call.
    steps          INTEGER     NOT NULL CHECK (steps >= 0),
    tools_used     TEXT[]      NOT NULL DEFAULT '{}',
    model          TEXT,
    prompt_tokens  INTEGER,
    completion_tokens INTEGER,
    seconds        NUMERIC(10, 3),

    ran_at         TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- One verdict per (run, flag). A second look at the same drift replaces the
    -- first rather than accumulating opinions nobody can choose between.
    CONSTRAINT triage_verdicts_one_per_flag UNIQUE (run_id, flag)
);

-- Read path for the memory: the most recent verdict per flag, which is what the
-- agent is shown before it starts. A view rather than a query in Python so the
-- definition of "what we already know about this flag" lives in one place.
CREATE OR REPLACE VIEW public.triage_memory AS
SELECT DISTINCT ON (flag)
    flag,
    run_id,
    outcome,
    cause,
    proposed_patch,
    ran_at
FROM public.triage_verdicts
ORDER BY flag, run_id DESC;
