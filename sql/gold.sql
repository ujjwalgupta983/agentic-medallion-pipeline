-- GOLD — what to do about it. Idempotent: safe to apply on every run.
--
-- Three plain BUSINESS views over silver, plus gold.pipeline_health, which is a
-- view over the run log rather than over the data and is described in its own
-- section at the foot of this file. Nothing is materialised, nothing is copied,
-- and there is no refresh step anywhere in the pipeline.
--
-- The split matters more than it looks: `GOLD_VIEWS` in src/pipeline/gold.py is
-- the register of the three business views and drives the coverage assertion in
-- `gold.verify`. pipeline_health is deliberately absent from it. If you are
-- adding a view, read the header on pipeline_health before you touch that dict.
--
-- WHY PLAIN VIEWS AND NOT MATERIALIZED VIEWS
--
-- A materialised view here would buy nothing and cost four things:
--
--   1. A REFRESH step, which is a second way for gold to be wrong — the data can
--      now be stale as well as incorrect, and "did anyone refresh it" becomes a
--      question every reader has to ask.
--   2. An ordering dependency. Refresh must follow the silver load, so the
--      orchestrator grows a rule that only matters because of the storage choice.
--   3. A staleness concept, i.e. a last_refreshed column, an SLA on it, and an
--      alert when it slips.
--   4. A broken first run. REFRESH ... CONCURRENTLY requires a UNIQUE index on
--      every view, and it *fails outright* against a matview that has never been
--      populated — so a clean database would need a non-concurrent first refresh
--      and a concurrent one thereafter. That is a branch in the orchestrator to
--      buy a property nobody asked for.
--
-- Against that: at 10,259 business rows every view below is a sequential scan of
-- roughly 2 MB and returns in single-digit milliseconds. Recomputing per query is
-- correct by construction — gold can never disagree with silver, because gold IS
-- silver, arithmetic applied at read time.
--
-- FLIP CONDITION, so this is a decision and not an assumption: materialise when a
-- single view's runtime exceeds roughly 1 second, or past ~10M silver rows,
-- whichever comes first. At that point ops_scorecard becomes an incrementally
-- maintained table keyed on (building, category, month) — see the month-grain
-- note on that view.
--
-- Inherited for free: silver loads inside one transaction and rolls back on a
-- grain violation, so a failed load leaves the previous good silver in place and
-- these views keep returning the previous good answer. Stale-but-correct beats
-- fresh-but-wrong, and no code here had to arrange it.
--
-- ---------------------------------------------------------------------------
-- THE HOUSE RULE: NO METRIC SHIPS WITHOUT ITS OWN DENOMINATOR ON THE SAME ROW.
--
-- On this data almost every metric covers far less than 100% of tickets: costs
-- are present on 63%, an SLA target on 60%, a resolution note on 85%, and a
-- measurable duration on 20%. A number published without the population it was
-- computed over is not a summary, it is a claim — and the specific failure this
-- pipeline exists to prevent is a dashboard reporting an average over 6,452 rows
-- as if it described 10,259. Every rate below therefore ships beside the count it
-- divided by, and the counts are the columns a reader should look at first.
--
-- NAMING CONVENTION, applied consistently:
--     *_count / *_tickets  absolute counts
--     *_rate               a proportion in 0..1
--     *_pct                a percentage in 0..100
-- Every rate uses NULLIF on its denominator, so an empty population yields NULL
-- ("we cannot say") rather than a division error or a fabricated zero.
-- ---------------------------------------------------------------------------
--
-- SHARED POPULATION RULES, applied identically by all three BUSINESS views
-- (pipeline_health reads no tickets and none of this applies to it):
--
--   * WHERE NOT is_test_row — 21 QA rows are excluded here and only here. Silver
--     keeps them, fully typed; gold's exclusion is one visible line of business
--     logic somebody can question rather than 21 rows that silently never existed.
--
--   * category NULL -> 'MISSING'. The 5 rows are NULL because the source's
--     category cell was empty (verified against bronze). 'MISSING' is kept
--     DISTINCT from the canonical 'UNKNOWN' value, which means something else
--     entirely: the source wrote '???' and the classification agent mapped it.
--     "nothing was written" and "something illegible was written" are different
--     facts and collapsing them would destroy the only signal that says which.
--
--   * category 'TEST' (13 rows) and 'UNKNOWN' (13 rows) are KEPT as ordinary
--     rows. 11 and 7 of them respectively are already excluded by is_test_row;
--     the survivors are real tickets whose category text is unhelpful. Gold
--     applies exactly one exclusion rule — the silver-computed is_test_row flag,
--     which has a documented definition and a test — and a category *value*
--     spelled 'TEST' is a claim in a text column, not evidence a ticket is fake.
--     They are visible and filterable rather than quietly gone.
--
--   * priority NULL -> 'UNMAPPED' (1,090 rows: 1,080 blank, 6 '???', 4 'null').
--
-- Consequence, and it is the point: the ticket counts in each of the three
-- business views sum to exactly 10,259 — every non-test row lands in exactly one
-- bucket in each view. tests/test_gold.py asserts that, because a bucketing rule
-- that silently drops rows is indistinguishable from one that works until you
-- count.

CREATE SCHEMA IF NOT EXISTS gold;

-- DROP + CREATE rather than CREATE OR REPLACE, deliberately: CREATE OR REPLACE
-- VIEW cannot add, remove, rename or retype a column, so the first change to a
-- view's shape would fail on deploy against an existing database and the fix
-- would be a manual DROP nobody wrote down.
--
-- No CASCADE. If an analyst has built something on top of a gold view, this DROP
-- fails loudly and the deploy stops — which is the correct outcome. CASCADE would
-- delete their work to make our deploy succeed.
DROP VIEW IF EXISTS gold.ops_scorecard;
DROP VIEW IF EXISTS gold.sla_performance;
DROP VIEW IF EXISTS gold.cost_by_building;
DROP VIEW IF EXISTS gold.pipeline_health;


-- ===========================================================================
-- gold.ops_scorecard — building x category x month
--
-- THE MOST IMPORTANT VIEW IN THE PROJECT, and the reason is the pair of columns
-- resolved_by_status and resolved_by_evidence.
--
-- `status` is a dropdown somebody last touched at an unknown time.
-- `is_resolved` is derived from the resolution note the technician wrote at the
-- moment the work happened. They disagree on 4,505 tickets. This view publishes
-- BOTH READINGS SIDE BY SIDE and never picks a winner, because picking one would
-- suppress the most actionable finding in the dataset: on the tickets where both
-- readings exist, the status field is wrong more often than it is right.
--
-- Expect the two columns to differ by roughly a third overall (3,292 vs 4,678).
-- That gap is the output, not a bug.
--
-- WHY MONTH GRAIN, when nothing queries by month today: month is the partition
-- key. At 10M rows with daily incremental loads this view becomes an incremental
-- table where a load touches only the current month's partition and the rest is
-- never recomputed. Designing the grain in now costs one date_trunc and makes
-- that migration a storage change instead of a redesign. It is deliberately
-- unused today and is the single cheapest thing here that pays off at 100x.
--
-- NULL MONTH IS A REAL BUCKET, NOT A DROPPED ROW. 9 non-test tickets have an
-- unparseable created_at. They appear with month = NULL and are NOT coalesced to
-- a sentinel date: a text column can carry an explicit 'MISSING' label without
-- pretending to be a value, but any DATE we invented would be indistinguishable
-- from real data in every chart it ever appeared in. The tradeoff, stated: a
-- downstream `WHERE month BETWEEN ...` drops them silently. The guard against
-- that is not a column, it is the sum test — SUM(tickets_created) = 10,259.
-- ===========================================================================
CREATE VIEW gold.ops_scorecard AS
SELECT
    building,
    COALESCE(category, 'MISSING')            AS category,
    -- NULL = created_at could not be parsed. Its own bucket, see above.
    date_trunc('month', created_at)::date    AS month,

    -- THE BASE DENOMINATOR. Every count below is a subset of this.
    count(*)                                 AS tickets_created,

    -- ---- reading 1: the status dropdown --------------------------------- --
    -- 'Resolved' and 'Closed' are the two terminal states in the source's six.
    count(*) FILTER (
        WHERE status IN ('Resolved', 'Closed')
    )                                        AS resolved_by_status,
    -- Its denominator. 9 non-test rows carry a junk status ('???', the literal
    -- string 'NULL', 'unknown') or SQL NULL, which is not a claim that the
    -- ticket is unresolved — it is the absence of a claim, and counting it as
    -- "not resolved" would silently inflate the backlog.
    count(*) FILTER (
        WHERE status IS NOT NULL
          AND upper(btrim(status)) NOT IN ('NULL', 'UNKNOWN', '???', 'N/A', '')
    )                                        AS status_known,

    -- ---- reading 2: what the technician wrote --------------------------- --
    count(*) FILTER (WHERE is_resolved)      AS resolved_by_evidence,
    -- Its denominator, and the reason the two readings are not directly
    -- comparable as raw counts: 1,575 tickets have no resolution note at all,
    -- so is_resolved is NULL — genuinely unknown, not false.
    count(*) FILTER (
        WHERE is_resolved IS NOT NULL
    )                                        AS evidence_available,

    -- ---- the finding ---------------------------------------------------- --
    count(*) FILTER (
        WHERE is_resolved IS NOT NULL
          AND is_resolved <> (status IN ('Resolved', 'Closed'))
    )                                        AS disagreements,
    -- The denominator for disagreement_rate: rows where BOTH readings exist and
    -- a comparison is therefore possible. Equal to evidence_available on this
    -- file — all 9 junk-status rows happen to have no note either — but they are
    -- separate facts and are computed separately so a future file cannot
    -- silently merge them.
    count(*) FILTER (
        WHERE is_resolved IS NOT NULL
          AND status IS NOT NULL
          AND upper(btrim(status)) NOT IN ('NULL', 'UNKNOWN', '???', 'N/A', '')
    )                                        AS comparable_tickets,

    -- TWO RATES, ON PURPOSE, because they answer two different questions and
    -- shipping only one of them is how a reader ends up quoting the wrong number.
    --
    --   disagreement_rate            — of the tickets where we CAN check, how
    --                                  often is the status field wrong? ~0.52.
    --                                  This is the honest rate: a denominator
    --                                  that includes 1,575 tickets which could
    --                                  never have disagreed dilutes the finding.
    --   disagreement_rate_of_created — the same numerator over every ticket,
    --                                  ~0.44. This is the 43.8% headline quoted
    --                                  in sql/silver.sql and tests/test_silver.py;
    --                                  it is published so the repo's own figure
    --                                  is a column here rather than an exercise.
    round(
        count(*) FILTER (
            WHERE is_resolved IS NOT NULL
              AND is_resolved <> (status IN ('Resolved', 'Closed'))
        )::numeric
        / NULLIF(count(*) FILTER (
            WHERE is_resolved IS NOT NULL
              AND status IS NOT NULL
              AND upper(btrim(status)) NOT IN ('NULL', 'UNKNOWN', '???', 'N/A', '')
        ), 0),
        4
    )                                        AS disagreement_rate,
    round(
        count(*) FILTER (
            WHERE is_resolved IS NOT NULL
              AND is_resolved <> (status IN ('Resolved', 'Closed'))
        )::numeric / NULLIF(count(*), 0),
        4
    )                                        AS disagreement_rate_of_created,

    -- ---- backlog -------------------------------------------------------- --
    -- Tickets created in this bucket whose note says the work is NOT done:
    -- 3,204 explicitly still open plus 823 closed as an unverified duplicate,
    -- which is a filing action rather than a repair.
    count(*) FILTER (WHERE is_resolved IS FALSE) AS open_backlog,
    -- open_backlog's honesty column. These tickets have no note, so they are
    -- neither in the backlog nor out of it, and the true backlog is somewhere in
    -- [open_backlog, open_backlog + backlog_unknown]. Publishing open_backlog
    -- alone would state the floor as if it were the number.
    count(*) FILTER (WHERE is_resolved IS NULL)  AS backlog_unknown
FROM silver.tickets
WHERE NOT is_test_row
GROUP BY building, COALESCE(category, 'MISSING'), date_trunc('month', created_at)::date;


-- ===========================================================================
-- gold.sla_performance — category x priority
--
-- READ THE CAVEAT BEFORE THE BREACH RATE. 8 of 2,056 measurable tickets met
-- their SLA. That is 99.6% breached, and publishing it as an operations headline
-- would be misleading in a way this whole pipeline is built to avoid.
--
-- The reason it is not an operations finding: median resolution time is 4,604
-- hours — 192 days — against a median target of 24 hours. created_at and
-- resolved_at behave as if they were generated independently in the source
-- system; 1,866 tickets even resolve BEFORE they were created. No maintenance
-- team on earth has a 192-day median on a 24-hour target. The breach rate is
-- measuring the source's timestamp integrity, not the team's performance.
--
-- The 8-of-2,056 breach rate is pinned in tests/test_gold.py; the EVIDENCE for
-- reading it as an artefact — 4,604 hours against a 24-hour target — is pinned in
-- tests/test_profile_expectations.py. If that distance ever closes, rewrite this
-- caveat before somebody deletes it as alarmism.
--
-- HOW THAT IS HANDLED HERE, rather than by deleting the metric:
--
--   1. breach_rate ships beside measurable_tickets, its denominator, and beside
--      met_count so the absolute (8) is visible and not just the ratio.
--   2. measurable_pct is on EVERY row: only 33% of tickets that carry an SLA
--      target can be measured against it at all.
--   3. The DISTRIBUTION is published — median and p90 resolution hours — next to
--      median_sla_hours, the target. Side by side, 4,604 against 24 explains
--      itself; a lone "0.4% compliance" does not.
--   4. resolution_vs_target makes it one number: ~192x over.
--   5. `reliability` is a computed per-row verdict, not a constant. It travels
--      with the data into any CSV export, notebook or BI tool — which is exactly
--      where a caveat written in a README gets separated from the number.
--
-- The metric is published because suppressing it would hide a real data-quality
-- finding; it is published labelled because publishing it bare would be a lie.
-- ===========================================================================
CREATE VIEW gold.sla_performance AS
SELECT
    COALESCE(category, 'MISSING')  AS category,
    COALESCE(priority, 'UNMAPPED') AS priority,

    -- THE BASE DENOMINATOR: every non-test ticket in this cell.
    count(*)                                              AS tickets,

    -- Denominator for everything SLA-related. sla_hours is NULL on 4,136 rows
    -- because 999 ("no SLA applies", 557 rows), 0 (unset, 484) and -1 (error, 9)
    -- are codes, not durations, and silver refuses them.
    count(*) FILTER (WHERE sla_hours IS NOT NULL)         AS tickets_with_active_sla,
    round(
        100.0 * count(*) FILTER (WHERE sla_hours IS NOT NULL) / NULLIF(count(*), 0),
        1
    )                                                     AS sla_coverage_pct,

    -- Carrying a target is not the same as being measurable against it: the
    -- ticket must also have a usable duration, which excludes open tickets and
    -- the 1,866 that resolve before they were created.
    count(*) FILTER (
        WHERE sla_hours IS NOT NULL AND resolution_hours IS NOT NULL
    )                                                     AS measurable_tickets,
    -- ON EVERY ROW, per the brief and per the house rule. Of the tickets that
    -- carry an SLA target, what share can actually be scored? ~33% overall.
    round(
        100.0 * count(*) FILTER (
            WHERE sla_hours IS NOT NULL AND resolution_hours IS NOT NULL
        ) / NULLIF(count(*) FILTER (WHERE sla_hours IS NOT NULL), 0),
        1
    )                                                     AS measurable_pct,

    -- ---- the distribution, over the measurable set only ----------------- --
    round(percentile_cont(0.5) WITHIN GROUP (
        ORDER BY resolution_hours
    ) FILTER (WHERE sla_hours IS NOT NULL)::numeric, 1)   AS median_resolution_hours,
    round(percentile_cont(0.9) WITHIN GROUP (
        ORDER BY resolution_hours
    ) FILTER (WHERE sla_hours IS NOT NULL)::numeric, 1)   AS p90_resolution_hours,
    -- The target, on the same row as the achievement. This pairing is the whole
    -- honesty mechanism: neither number misleads when you can see the other.
    round(percentile_cont(0.5) WITHIN GROUP (
        ORDER BY sla_hours
    ) FILTER (WHERE resolution_hours IS NOT NULL)::numeric, 1)
                                                          AS median_sla_hours,
    round(
        percentile_cont(0.5) WITHIN GROUP (ORDER BY resolution_hours)
            FILTER (WHERE sla_hours IS NOT NULL)::numeric
        / NULLIF(percentile_cont(0.5) WITHIN GROUP (ORDER BY sla_hours)
            FILTER (WHERE resolution_hours IS NOT NULL)::numeric, 0),
        1
    )                                                     AS resolution_vs_target,

    -- ---- compliance, with its denominator ------------------------------- --
    count(*) FILTER (WHERE sla_met)                       AS met_count,
    count(*) FILTER (WHERE NOT sla_met)                   AS breach_count,
    round(
        count(*) FILTER (WHERE NOT sla_met)::numeric
        / NULLIF(count(*) FILTER (WHERE sla_met IS NOT NULL), 0),
        4
    )                                                     AS breach_rate,

    -- The caveat, computed per row and carried with the data.
    -- The 10x threshold is not tuned: it is an order of magnitude past the
    -- target, which is far outside anything a real operation produces, so
    -- crossing it is evidence about the timestamps rather than about the work.
    CASE
        WHEN count(*) FILTER (
            WHERE sla_hours IS NOT NULL AND resolution_hours IS NOT NULL
        ) = 0
            THEN 'no measurable tickets — breach_rate is NULL, not zero'
        WHEN percentile_cont(0.5) WITHIN GROUP (ORDER BY resolution_hours)
                 FILTER (WHERE sla_hours IS NOT NULL)
             > 10 * percentile_cont(0.5) WITHIN GROUP (ORDER BY sla_hours)
                 FILTER (WHERE resolution_hours IS NOT NULL)
            THEN 'UNRELIABLE: median resolution exceeds the target by >10x. '
                 'created_at/resolved_at are not consistent in the source, so '
                 'breach_rate measures timestamp integrity, not team performance'
        ELSE 'breach_rate is operationally meaningful for this cell'
    END                                                   AS reliability
FROM silver.tickets
WHERE NOT is_test_row
GROUP BY COALESCE(category, 'MISSING'), COALESCE(priority, 'UNMAPPED');


-- ===========================================================================
-- gold.cost_by_building — building x category
--
-- Spend concentration: which sites and which trades absorb the maintenance
-- budget. The one thing that could go wrong here is a reader treating total_cost
-- as the site's actual spend. It is not — it is the spend on the 63% of tickets
-- that carry a cost — so cost_coverage_pct rides on every row and is the second
-- column anyone should read.
--
-- total_cost is deliberately NOT grossed up by dividing through the coverage
-- rate. That would produce a plausible-looking number with no observation behind
-- it, and the missing 37% is very unlikely to be missing at random.
-- ===========================================================================
CREATE VIEW gold.cost_by_building AS
SELECT
    building,
    COALESCE(category, 'MISSING') AS category,

    -- THE DENOMINATOR, and the first column after the keys on purpose.
    count(*)                                        AS ticket_count,
    count(cost_usd)                                 AS tickets_with_cost,
    round(100.0 * count(cost_usd) / NULLIF(count(*), 0), 1)
                                                    AS cost_coverage_pct,

    -- Over tickets_with_cost, never over ticket_count. NULL is a missing
    -- observation, not a zero: 3,828 rows carry a sentinel ('N/A', 'TBD',
    -- 'error', -1, -999) that silver refused, and treating those as $0 would
    -- understate every building's spend by an unknown amount.
    COALESCE(round(sum(cost_usd), 2), 0)            AS total_cost,
    round(percentile_cont(0.5) WITHIN GROUP (ORDER BY cost_usd)::numeric, 2)
                                                    AS median_cost,

    -- The 295 genuine zeros silver deliberately KEPT (an in-house fix plausibly
    -- costs nothing; demotion requires impossibility, not unusualness). Surfaced
    -- because a zero pulls the median down and a reader is entitled to know how
    -- many there are before concluding the median is low.
    count(*) FILTER (WHERE cost_usd = 0)            AS zero_cost_tickets
FROM silver.tickets
WHERE NOT is_test_row
GROUP BY building, COALESCE(category, 'MISSING');


-- ===========================================================================
-- gold.pipeline_health — one row per pipeline stage, over public.pipeline_runs
--
-- READ THIS FIRST IF YOU ARE ADDING A GOLD VIEW.
--
-- THIS VIEW MUST NEVER BE ADDED TO `GOLD_VIEWS` IN src/pipeline/gold.py.
-- That dict drives `gold.verify`, which asserts that every view named in it
-- accounts for exactly the non-test silver population (10,259 tickets today).
-- pipeline_health has no such denominator and cannot have one — its population
-- is RUNS, not tickets, and it never reads silver.tickets at all. Adding it to
-- GOLD_VIEWS would make `sum(<some column>) = 10,259` the pass condition for a
-- table of run durations, which fails on the first build and keeps failing. The
-- rule the two facts encode: GOLD_VIEWS is the register of BUSINESS views, not
-- the register of things in the gold schema. tests/test_gold.py pins both
-- halves — that this view exists, and that verify() still passes with it there.
--
-- WHY IT LIVES IN gold AT ALL, given that sql/schema.sql puts run telemetry in
-- `public` specifically "so nobody accidentally joins run telemetry into a
-- business query". Two answers. `gold` is the schema an analyst is GRANTed, and
-- a health dashboard is something an analyst should be able to read without
-- also being handed bronze. And the boundary that comment protects is the JOIN —
-- a query that mixes ticket counts with run durations and produces a number that
-- means neither. This view never touches silver.tickets, so it cannot commit
-- that error; it reads pipeline_runs and nothing else.
--
-- THE HOUSE RULE APPLIES HERE TOO, and it took some thought about what the
-- honest analogue is when the population is runs rather than tickets. A duration
-- percentile is a claim about a distribution, so its denominator is HOW MANY
-- RUNS IT WAS COMPUTED OVER — `runs_measured` — and a failure rate's denominator
-- is how many runs were in the window at all — `runs_in_window`. Both ship on
-- every row, ahead of the numbers that divide by them, exactly as
-- cost_coverage_pct does in cost_by_building. A p90 over three runs is not a p90
-- and this view has to say so on the row rather than in a README.
--
-- WHAT IT DELIBERATELY DOES NOT DO: name any stage. STAGES is a tuple in
-- src/pipeline/run.py and it grows; this view GROUPs BY whatever is in the table,
-- so a fourth stage appears as a fourth row on the run it first writes, with no
-- DDL and no edit here.
-- ===========================================================================
CREATE VIEW gold.pipeline_health AS
WITH declared AS (
    SELECT
        -- THE WINDOW. Named in a CTE and published as a column rather than
        -- inlined as a literal in three places, because a reader looking at
        -- failure_rate has to know what "recently" means to know what the number
        -- says.
        --
        -- 20 runs, and it is a count window rather than a time window on
        -- purpose. `started_at > now() - interval '30 days'` reads more naturally
        -- and is worse here: it makes the denominator depend on how often the
        -- pipeline happened to run, so a quiet fortnight empties the view and the
        -- dashboard goes blank exactly when somebody is asking why nothing has
        -- run. A count window always has something to say. 20 is chosen against
        -- min_runs_for_p90 below — comfortably above it, so the percentile has
        -- room to mean something — and against the cadence: at one run a night it
        -- is about three weeks, long enough that a regression from last Tuesday
        -- is still visible and short enough that a fix from last month has aged
        -- out. Flip condition: move to a time window if runs ever become frequent
        -- and irregular enough that "the last 20" spans an unpredictable period.
        20::int AS window_runs,

        -- DERIVED, NOT CHOSEN. percentile_cont interpolates between the ordered
        -- observations at index floor(0.9*(n-1)) and the next one up. That pair
        -- is the two SLOWEST runs whenever 0.9*(n-1) >= n-2, i.e. whenever
        -- n <= 11 — so for eleven runs or fewer, p90 is the maximum wearing a
        -- percentile's name and carries no information about the tail. At n = 12,
        -- 0.9*11 = 9.9 lands between the 10th and 11th of 12 and a third run
        -- finally gets a say. Hence 12, and hence the `reliability` verdict
        -- below rather than a silently misleading number.
        12::int AS min_runs_for_p90
),

runs AS (
    SELECT
        r.stage,
        r.run_id,
        r.status,
        r.rows_in,
        r.rows_out,
        r.started_at,
        r.finished_at,
        r.detail,
        -- NULL while a run is still in flight, and left NULL rather than
        -- measured against now(): a duration that grows every time you SELECT is
        -- not an observation, and counting it would put a partial number into a
        -- percentile of complete ones.
        CASE
            WHEN r.finished_at IS NOT NULL
                THEN round(extract(epoch FROM (r.finished_at - r.started_at))::numeric, 3)
        END AS duration_seconds,
        -- Ordered by run_id, not by started_at. run_id is a BIGSERIAL, so it is
        -- the only strictly increasing thing on the row; two runs that start in
        -- the same clock tick would tie on started_at and "the last run" would
        -- become whichever the planner returned first.
        row_number() OVER (PARTITION BY r.stage ORDER BY r.run_id DESC) AS recency
    FROM public.pipeline_runs r
),

windowed AS (
    SELECT runs.* FROM runs CROSS JOIN declared WHERE runs.recency <= declared.window_runs
),

-- The two most recent SUCCESSFUL runs per stage, which is what a rows-out delta
-- has to be computed between. Comparing the last two runs regardless of status
-- would make every delta after a failure read as "rows_out fell to NULL", which
-- is a fact about the failure and not about the data.
successes AS (
    SELECT
        stage,
        run_id,
        rows_out,
        row_number() OVER (PARTITION BY stage ORDER BY run_id DESC) AS ok_recency
    FROM public.pipeline_runs
    WHERE status = 'ok'
),

rows_out_change AS (
    SELECT
        latest.stage,
        latest.run_id                       AS last_ok_run_id,
        latest.rows_out                     AS last_ok_rows_out,
        earlier.rows_out                    AS previous_ok_rows_out,
        latest.rows_out - earlier.rows_out  AS rows_out_delta
    FROM successes latest
    LEFT JOIN successes earlier
           ON earlier.stage = latest.stage AND earlier.ok_recency = 2
    WHERE latest.ok_recency = 1
),

agg AS (
    SELECT
        stage,
        -- THE FAILURE RATE'S DENOMINATOR: every run in the window whatever its
        -- status, including one still running. Excluding in-flight or unfinished
        -- runs would quietly make the failure rate look better than it is, which
        -- is the one direction a health metric must never round.
        count(*)                                          AS runs_in_window,
        -- THE PERCENTILES' DENOMINATOR: completed, SUCCESSFUL runs only. A run
        -- that failed after 0.3s is a real duration and a useless one — it would
        -- drag p50 down and make the stage look faster than it has ever been.
        -- "How long does this stage take" is a question about the runs that did
        -- the work.
        count(*) FILTER (
            WHERE status = 'ok' AND duration_seconds IS NOT NULL
        )                                                 AS runs_measured,
        count(*) FILTER (WHERE status = 'failed')         AS failures_in_window,
        count(*) FILTER (WHERE status = 'running')        AS in_flight_in_window,
        round(percentile_cont(0.5) WITHIN GROUP (
            ORDER BY duration_seconds
        ) FILTER (WHERE status = 'ok')::numeric, 3)       AS p50_duration_seconds,
        round(percentile_cont(0.9) WITHIN GROUP (
            ORDER BY duration_seconds
        ) FILTER (WHERE status = 'ok')::numeric, 3)       AS p90_duration_seconds,
        max(duration_seconds) FILTER (WHERE status = 'ok') AS max_duration_seconds
    FROM windowed
    GROUP BY stage
)

SELECT
    a.stage,

    -- ---- the denominators, first, per the house rule --------------------- --
    (SELECT window_runs FROM declared)      AS window_runs,
    a.runs_in_window,
    a.runs_measured,
    -- The gap between the two, made a number so nobody has to subtract. 100%
    -- means every run in the window finished and succeeded.
    round(100.0 * a.runs_measured / NULLIF(a.runs_in_window, 0), 1)
                                            AS measured_coverage_pct,

    -- ---- the last run, whatever happened to it --------------------------- --
    -- Deliberately the last run and not the last SUCCESSFUL run: the first thing
    -- a health view has to be able to say is "the most recent attempt failed".
    l.run_id                                AS last_run_id,
    l.status                                AS last_status,
    l.started_at                            AS last_started_at,
    l.finished_at                           AS last_finished_at,
    l.duration_seconds                      AS last_duration_seconds,
    l.rows_in                               AS last_rows_in,
    l.rows_out                              AS last_rows_out,
    -- Carries silver's flag-drift verdict (see FLAG_DRIFT_THRESHOLD in
    -- src/pipeline/silver.py), which is the whole reason the warning is written
    -- to pipeline_runs.detail instead of only to the log.
    l.detail                                AS last_detail,

    -- ---- rows out, run over run ------------------------------------------ --
    d.previous_ok_rows_out,
    -- NULL when there is no earlier successful run, never 0. A first run has not
    -- "changed by zero rows"; there is nothing to have changed from, and a 0
    -- here would read as a stable pipeline on a database where nothing has ever
    -- run twice.
    d.rows_out_delta,

    -- ---- failures, over the window --------------------------------------- --
    a.failures_in_window,
    a.in_flight_in_window,
    round(a.failures_in_window::numeric / NULLIF(a.runs_in_window, 0), 4)
                                            AS failure_rate,

    -- ---- duration distribution, over runs_measured ----------------------- --
    a.p50_duration_seconds,
    a.p90_duration_seconds,
    a.max_duration_seconds,

    -- The caveat, computed per row and travelling with the data — the same
    -- device gold.sla_performance uses, for the same reason: a warning that
    -- lives in a README gets separated from the number the first time somebody
    -- exports a CSV.
    CASE
        WHEN a.runs_measured = 0
            THEN 'no completed successful run in the window — every duration '
                 'column is NULL, not zero'
        WHEN a.runs_measured < (SELECT min_runs_for_p90 FROM declared)
            THEN 'p90 over ' || a.runs_measured || ' runs interpolates between the two '
                 'slowest of them: read it as the maximum, not as a tail estimate'
        ELSE 'durations computed over ' || a.runs_measured || ' successful runs'
    END                                     AS reliability
FROM agg a
JOIN runs l ON l.stage = a.stage AND l.recency = 1
LEFT JOIN rows_out_change d ON d.stage = a.stage;
