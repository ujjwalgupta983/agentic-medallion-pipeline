-- GOLD — what to do about it. Idempotent: safe to apply on every run.
--
-- Three plain views over silver. Nothing is materialised, nothing is copied, and
-- there is no refresh step anywhere in the pipeline.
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
-- SHARED POPULATION RULES, applied identically by all three views:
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
-- Consequence, and it is the point: the ticket counts in every view below sum to
-- exactly 10,259 — every non-test row lands in exactly one bucket in each view.
-- tests/test_gold.py asserts that, because a bucketing rule that silently drops
-- rows is indistinguishable from one that works until you count.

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
