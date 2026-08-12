# Dimensional model — and why reconciliation is N/A

A **design document, not a migration.** No DDL below has been applied and none is scheduled to be;
the SQL is written to be correct against `sql/schema.sql`, `sql/silver.sql` and `sql/gold.sql` so
the recommendation can be checked rather than admired, and §7 argues that building it now would be
premature.

"Good to have #3" has two halves that deserve different answers. **The dimensional model is a real
omission and is written out in full. Cross-source reconciliation cannot be demonstrated with one
input file, and §6 says so plainly rather than inventing a second source to have something to
show.** Every number below was measured against the loaded database or the files in this repository;
the command is given the first time each appears. Where the sketch in [`docs/REVIEW.md`](REVIEW.md)
turned out to be stale, the stale figure is named.

```mermaid
flowchart TB
  subgraph star["THE STAR — a recommendation, not a build"]
    F["fact_ticket<br/>grain: one row per source line<br/>10,280 rows · 10,259 business"]
    DB["dim_building<br/>18 members"]
    DC["dim_category<br/>70 raw labels → 14 members<br/>SCD Type 2"]
    DP["dim_priority<br/>6 members"]
    DD["dim_date<br/>day grain, month attribute"]
    DB --> F
    DC --> F
    DP --> F
    DD --> F
  end
  SEED["seeds/category_map.csv<br/>39 code · 30 model · 1 human"] -.->|"source of truth"| DC
  MAP["transform.PRIORITY_MAP<br/>11 keys"] -.->|"source of truth"| DP
```

---

## 1. `fact_ticket` — the grain is already settled

**One row per line of one source file, identified by `(source_file, source_row)`.** That is not a
proposal; it is the grain `silver.tickets` has, and three independent mechanisms defend it — none of
them a comment:

| Where | Mechanism |
|---|---|
| `transform.py` | `transform()` raises `grain broken: N rows in, M rows out` unless the two match |
| `sql/silver.sql` | `PRIMARY KEY (source_file, source_row)` — a fan-out is a constraint violation, not a silent inflation |
| `silver.py` | `load()` compares `count(silver)` against `count(bronze)` **inside the transaction** and raises `GRAIN VIOLATION` — rolling back — on a difference |

A fourth restatement lives one layer up: `gold.verify()` in `gold.py` re-derives each view's
denominator and asserts it equals the non-test population. §2 argues it is already the dimensional
integrity check, written before there were dimensions.

So declaring the grain costs nothing and inherits four enforcement points. **The hard part of
dimensional modelling — agreeing what one row means and then defending it — is done.**

### Measures

Four, and only one is additive.

```sql
SELECT count(*), count(cost_usd), count(resolution_hours), count(sla_hours), count(is_resolved)
FROM silver.tickets WHERE NOT is_test_row;
```

| Measure | Type | Observed on | Note |
|---|---|---:|---|
| `cost_usd` | additive | 6,452 / 10,259 (62.9%) | 295 genuine zeros kept |
| `resolution_hours` | non-additive | 3,453 / 10,259 (33.7%) | averages and percentiles only |
| `sla_hours` | non-additive target | 6,144 / 10,259 (59.9%) | a target the ticket carries, not an achievement |
| `sla_met` | tri-state flag | 2,056 scored | 8 met, 2,048 breached, 8,203 NULL |

The observation column is not decoration: gold's house rule — *no metric ships without its own
denominator on the same row* — exists because all four sit far below 10,259. A fact table published
without them re-creates the exact failure the rule prevents, so the count of observations is itself
a measure.

**`sla_hours` does not belong on `dim_priority`, and that is measured rather than assumed.** The
obvious shortcut is to hang the target off the level. It is wrong here — the target is independent
of the level, every one of the five targets appearing against every one of the five levels in
roughly equal numbers:

```sql
SELECT priority, sla_hours, count(*) FROM silver.tickets
WHERE NOT is_test_row AND sla_hours IS NOT NULL GROUP BY 1, 2 ORDER BY 1, 2;
-- 30 rows; CRITICAL/4h = 269, CRITICAL/72h = 245, LOW/4h = 240, LOW/72h = 257 …
```

Flip condition: if a future source derives the target from the priority, the column moves to
`dim_priority` and the fact keeps only the achievement.

### Degenerate dimensions

Attributes that stay on the fact row because they have no attributes of their own: **`ticket_id`**
(the classic case — `count(ticket_id)` and `count(DISTINCT ticket_id)` both return 10,258 against
10,280 rows, so it is unique where present and still not a key, because 22 sentinel ids are real
tickets with a broken key); **`status`**, kept raw because it is half of `ops_scorecard`'s headline
finding; **`quality_flags`**, an eleven-term closed vocabulary; **`dup_claim_target`**, a parsed and
deliberately unverified pointer; and **`source_file` / `source_row` / `run_id`**, the lineage that
§6 shows is also the seam a second source arrives through.

**Rejected: a junk dimension for the flags.** Collapsing housekeeping flags into one `dim_quality`
row per observed combination saves nothing when the fact holds a single `TEXT` column, and breaks
the one query that matters — `quality_flags LIKE '%negative_duration%'`. Flip condition: past ~20
vocabulary terms with analysts filtering on combinations, at which point a bitmask plus a decode
dimension beats string matching.

**Rejected: an accumulating-snapshot fact.** A maintenance ticket is a natural milestone candidate —
created, assigned, parts ordered, resolved, verified. This source carries two timestamps and no
event history, so four of five milestone columns would be permanently NULL and the accumulating half
would never accumulate. Flip condition: a ticket-event or status-history feed. The grain declared
above survives that change, which is why it is the right one to commit to now.

---

## 2. The dimensions, measured

| Dimension | Key today | Cardinality | Source of truth today | Unknown member |
|---|---|---:|---|---|
| `dim_building` | `building` (natural) | **18** — 17 sites + `UNKNOWN` | none — the distinct values of the column | `UNKNOWN` (30 silver rows, 9 in gold) |
| `dim_category` | surrogate (§3) | **14** — 11 business + `UNKNOWN` + `TEST` + `MISSING` | `seeds/category_map.csv`, 70 reviewed rows | three of them, meaning different things |
| `dim_priority` | `priority` (natural) | **6** — 5 levels + `UNMAPPED` | `transform.PRIORITY_MAP`, 11 keys | `UNMAPPED` (1,090 silver rows, 1,081 in gold) |
| `dim_date` | `date_key` (surrogate) | 547 days / 19 months observed | derived; no table exists | one sentinel key with a NULL date (§4) |

```sql
SELECT count(DISTINCT building) FROM silver.tickets;                     -- 18
SELECT count(DISTINCT priority) FROM bronze.tickets;                     -- 22 raw values
SELECT count(DISTINCT created_at::date), count(DISTINCT date_trunc('month', created_at))
FROM silver.tickets;                                                     -- 547, 19
```

### The coverage rule has a dimensional analogue, and `gold.verify()` already enforces it

Gold's rule is *no metric without its denominator*. Its exact counterpart here is **no fact row
without a dimension key**: every dimension carries an explicit member for "we could not establish
this", and no row is ever allowed to fall out of an aggregate because its key was NULL.

Both halves are already built. `building` is `NOT NULL` and junk becomes the literal token `UNKNOWN`
with a flag — that *is* an unknown member. Gold coalesces the remaining NULL keys to `'MISSING'` and
`'UNMAPPED'` in all three business views. And `gold.verify()` proves it worked, refusing the build
unless each view's denominator sums to the non-test population. Its error message is the clearest
statement of the rule anywhere in the repo: *"Every business row must land in exactly one bucket of
every view; a difference means a grouping key or a filter is dropping rows silently."*

```sql
SELECT sum(tickets_created) FROM gold.ops_scorecard;    -- 10259
SELECT sum(tickets)         FROM gold.sla_performance;  -- 10259
SELECT sum(ticket_count)    FROM gold.cost_by_building; -- 10259
```

Under a star this check gets stronger and cheaper: dimension keys declared as foreign keys make an
unresolvable key *unrepresentable* rather than merely detected, and the denominator sum degrades
from a correctness gate to a belt-and-braces assertion. That is the only argument in this document
where the star improves a guarantee rather than an ergonomic — and it is also the argument against
hurrying, because the check it would subsume is currently working.

### Three kinds of unknown, and why they must not merge

`sql/gold.sql`'s SHARED POPULATION RULES already refuse to collapse them. Restated dimensionally:

| Member | Means | Tickets (non-test) |
|---|---|---:|
| `MISSING` | the category cell was empty — **nothing was written** | 2 |
| `UNKNOWN` | the source wrote `'???'` / `'NULL'` / `'unknown'` — **something illegible was written** | 6 |
| `TEST` | the source wrote `'DELETE ME'` / `'test'` / `'asdf'` — **leaked test data** | 2 |

```sql
SELECT category, sum(tickets) FROM gold.sla_performance GROUP BY 1 ORDER BY 2 DESC;
-- …ACCESS_CONTROL 348, UNKNOWN 6, MISSING 2, TEST 2
```

The counts are tiny; the distinction is not. Only one of "we were told nothing" and "we were told
something unusable" is a data-entry gap somebody can go and fix, and collapsing them destroys the
signal that says which.

**Against the review's sketch,** which lists `dim_category` as *"11 canonical +
UNKNOWN/TEST/MISLANDED"*: `MISLANDED` is declared in `categories.CANONICAL` but **no raw value maps
to it.** The two candidates the docstring names were classified on their meaning instead — `cold` →
`HVAC` (0.90), `pipe burst` → `PLUMBING` (1.00) — so it is an available escape hatch with no
population, which is the right state for one nobody needed. The sketch also omits `MISSING`, which
gold introduces. **Measured membership is 14: 11 + `UNKNOWN` + `TEST` + `MISSING`, with `MISLANDED`
declared and empty.**

### `dim_priority`, and the review's "22 spellings"

Five levels, enforced by the `priority_canonical` CHECK in `sql/silver.sql`, plus `UNMAPPED`. The
review's *"5 levels from 22 spellings"* conflates two counts. Measured: **22 distinct raw values**,
of which **19 are spellings of a level** — folding on case, exactly the **11 keys of
`PRIORITY_MAP`** — and **3 are not spellings at all**: `''` (1,080 rows), `'???'` (6), `'null'` (4)
— 1,090 rows in silver, of which the 1,081 non-test ones are gold's `UNMAPPED` bucket. So: **5
levels from 19 spellings via 11 map keys, with 3 junk values routed to `UNMAPPED`.**

`PRIORITY_MAP` needs no other home — this is `transform.py`'s flagship "where AI does not help"
example, and the argument survives being called a dimension. `NORMAL` stays separate from `MEDIUM`
(534 rows) because silver preserves a distinction gold can collapse deliberately; in star terms
`dim_priority` should carry both `level` and a `severity_band` rollup so a report can choose.
Nothing asks for the rollup today.

### `dim_building` — the dimension with no curated source of truth

The honest observation is what is missing. Unlike `dim_category`, there is no reviewed seed:
`normalise_building()` matches six sentinel spellings (four occur in this file) and passes
**everything else through verbatim.** A typo in a future delivery becomes an eighteenth site
silently, and every per-site aggregate splits with nothing raising.

Cheap fix: `seeds/building_map.csv`, shaped like `category_map.csv` minus `confidence`, populated by
hand from the 21 distinct raw values, plus a flag when a delivery contains a value the seed has
never seen. Not an agent's job — the input space is closed and enumerable, which is the
`PRIORITY_MAP` argument. Flip condition: the first delivery introducing a building name outside the
current 21, or a site rename.

### Surrogate keys on two dimensions, not four

Textbook Kimball surrogates everything. Here **only `dim_category` and `dim_date` get one;
`dim_building` and `dim_priority` keep natural text keys.** Surrogates buy Type 2 versioning,
insulation from an externally-owned key that changes, and narrow joins. Only `dim_category` needs
the first (§3). The second does not apply — `'HQ Floor 1'` and `'CRITICAL'` are values this pipeline
canonicalises itself. The third is irrelevant at 10,259 rows, where every gold view is a ~2 MB
sequential scan returning in single-digit milliseconds.

Flip condition, and it is the same event twice: the day a second source arrives with its own
building spellings, or the day a site is renamed and published reports must keep the old name,
`dim_building` gets a surrogate and a raw-value alias table — exactly the shape `dim_category`
already has. The asymmetry is temporary and the migration is known.

---

## 3. `dim_category` is a slowly-changing dimension, and the agent already built it

The reason this is the section worth the most is that **nothing has to be built for the claim to be
true.** `seeds/category_map.csv` is not a lookup table a dimension could be derived from. Column for
column, it *is* a conformed dimension:

| Seed column | Dimensional role |
|---|---|
| `raw_value` | the **natural key** — 70 distinct source labels |
| `canonical` | the attribute every gold view groups on — 13 values present |
| `decided_by` | **provenance**: `code` (39), `model` (30), `human` (1) |
| `confidence` | the model's own certainty — 6 rows below 1.00, 4 below 0.90 |
| `reason` | the audit note |
| `tickets` | a *profile* measure, not a dimension attribute — see below |

```sh
python3 -c "import csv,collections; r=list(csv.DictReader(open('seeds/category_map.csv'))); \
print(len(r), collections.Counter(x['decided_by'] for x in r))"
# 70 Counter({'code': 39, 'model': 30, 'human': 1})
```

**Its grain is one row per raw label, not one per canonical category.** That is why it is a
dimension and not an enum: it holds the mapping *and its justification*, and the mapping is the
thing that changes.

Two details. `decided_by = human` is a value `write_seed()` cannot produce — it writes only
`"model"` or `"code"` — so the single human row (`DELETE ME → TEST`, overriding the model's
`UNKNOWN`) was hand-edited and its `reason` records the argument. That is a real audit trail and
exactly what an SCD's provenance column is for. Conversely `tickets` is a snapshot of this
delivery's counts living inside a dimension: useful for review, wrong as an attribute, and stale the
moment a second file lands. In a built dimension it moves to a profiling table; the fact counts
tickets.

### The decision: **Type 2 on `raw_value`, with a narrow Type 1 exception**

| Type | Verdict |
|---|---|
| **Type 0** (fixed) | Rejected. The map is *expected* to change — new labels arrive with new deliveries, and prompt versions move existing verdicts. |
| **Type 1** (overwrite) | Rejected, and it is what happens today. A reclassification silently rewrites history: every past report grouped on the old canonical becomes unreproducible with no record that anything moved. For a mapping produced by a *model*, where a prompt edit can move a verdict, that is not acceptable. |
| **Type 3** (previous-value column) | Rejected. Holds exactly one prior value; `prompt_version` is already a first-class concept in `ClassificationRun`, so a second revision would overwrite the first. |
| **Type 2** (new row per version) | **Chosen.** A reclassification appends a row; the old member survives and every fact pointing at it keeps pointing at it. |

The tie-breaker is cost, and it is near zero. The dimension is 70 rows; reclassifying **every label
quarterly for ten years** yields 2,800 — fewer than `gold.ops_scorecard` publishes today (3,150).
Type 2 is normally rejected on storage or join complexity, and neither argument survives contact
with these numbers.

```sql
-- DESIGN ONLY — not applied anywhere in this repository.
CREATE TABLE gold.dim_category (
    category_key   BIGINT       GENERATED ALWAYS AS IDENTITY,
    raw_value      TEXT         NOT NULL,              -- natural key
    canonical      TEXT         NOT NULL,              -- CHECK against categories.CANONICAL
    decided_by     TEXT         NOT NULL
                   CHECK (decided_by IN ('code', 'model', 'human')),
    confidence     NUMERIC(3,2) NOT NULL CHECK (confidence BETWEEN 0 AND 1),
    reason         TEXT         NOT NULL DEFAULT '',
    -- provenance the seed does not carry but ClassificationRun already computes
    model          TEXT,
    prompt_version INTEGER,
    -- the Type 2 machinery
    valid_from     TIMESTAMPTZ  NOT NULL,
    valid_to       TIMESTAMPTZ,                        -- NULL = current
    is_current     BOOLEAN      NOT NULL,
    countersigned  BOOLEAN      NOT NULL DEFAULT FALSE,  -- the HITL gate, below
    PRIMARY KEY (category_key)
);

-- Exactly one current row per raw label. The invariant is a constraint, not a convention.
CREATE UNIQUE INDEX dim_category_current
    ON gold.dim_category (raw_value) WHERE is_current;
```

**The Type 1 exception, stated so it cannot be stretched:** a change to `reason` alone — a typo, an
expanded abbreviation — is an overwrite, because it changes the explanation and not the mapping, and
versioning prose would make the history unreadable. A change to `canonical`, `decided_by` or
`confidence` is always a new row.

### What happens when the agent reclassifies a label that already has history

Say a prompt revision moves `Misc` (176 tickets, currently `GENERAL` at confidence 0.80) to
`UNKNOWN`:

1. The existing row closes — `valid_to = now()`, `is_current = FALSE`. **Not deleted, not edited.**
2. A new row is inserted with a new `category_key`, the new `canonical`, `confidence`,
   `prompt_version` and `model`, and `valid_from = now()`.
3. **Every existing fact keeps its old `category_key`.** Rows loaded before the change still resolve
   to `GENERAL`; rows loaded after resolve to `UNKNOWN`.

Step 3 is the whole value of Type 2: past aggregates become stable *by default*. A report run last
quarter re-runs today and returns the same numbers — the property this repository cares about
everywhere else, where `make run` is deterministic and `make eval` replays a committed cassette.

**And today the pipeline cannot do step 3.** `silver.tickets.category` stores the *canonical*, not
the raw label, which is recoverable only from `bronze.raw_tickets.record_content ->> 'category'`.
The load is `TRUNCATE` + `INSERT` in one transaction (`silver.load()`), so changing the seed and
running `make run` makes **every historical row silently adopt the new canonical.** Nothing raises,
no count moves, and `gold.verify()` still passes — because the coverage check asks whether rows land
in *a* bucket, not whether they land in the *same* bucket as yesterday.

So `dim_category`'s effective SCD type today is **Type 1, whether or not anybody chose it.** Type 2
needs two changes, the first already recommended in the README for an unrelated reason:

1. **Store `category_raw` on the silver row.** README §3 proposes exactly this so a remap becomes a
   set-based `UPDATE` instead of a full re-transform. The same column is what lets a fact resolve to
   a *versioned* member rather than the *current* one.
2. **Resolve the key at load time, not query time.** The fact stores the `category_key` current when
   the row was loaded; `transformed_at` and `run_id` already record when that was.

### Restating past aggregates — publish both readings, as this repo already does

Once versions exist there are two legitimate answers to "how many `GENERAL` tickets last quarter",
and silently picking one is the mistake:

| Reading | Join | Answers |
|---|---|---|
| **as-was** | `fact.category_key = dim.category_key` | what the report said when published. Stable forever. |
| **as-is** | `fact.category_raw = dim.raw_value AND dim.is_current` | today's belief applied to all history. Keeps trends comparable across a reclassification. |

```sql
-- as-was: the number that was published
SELECT d.canonical, count(*) FROM gold.fact_ticket f
JOIN gold.dim_category d ON d.category_key = f.category_key
GROUP BY 1;

-- as-is: today's mapping, applied to all history
SELECT d.canonical, count(*) FROM gold.fact_ticket f
JOIN gold.dim_category d ON d.raw_value = f.category_raw AND d.is_current
GROUP BY 1;
```

**Recommendation: publish both, side by side, and never restate in place.** Not a novel suggestion —
it is the pattern `gold.ops_scorecard` already uses for `resolved_by_status` against
`resolved_by_evidence`, refusing to pick a winner between two readings and publishing the 4,505-row
gap as a first-class metric. A reclassification is the same shape of problem, and the difference
between the two readings is information. The natural third column is `reclassified_tickets` — the
count where they disagree — which is zero until the map first changes and is the alert when it does.

Flip condition: if the two readings never diverge by more than a rounding error over a year, drop
the as-was report and keep the versions purely as an audit record.

### The HITL gate becomes a dimension-level policy

Review item #5 is *"human-in-the-loop is a convention, not a gate"*. As a dimension the gate has an
obvious home: **a new member with `decided_by = 'model'` and `confidence < 0.90` lands with
`is_current = FALSE` and `countersigned = FALSE`, and facts keep resolving to the previous current
member until a human flips it.** No run is blocked, and "what is the agent proposing that nobody has
approved" becomes a `SELECT`.

Measured against today's seed, that gate withholds **4 of 70 labels covering 517 tickets**: `???` →
`UNKNOWN` (0.50, 3 tickets), `Maintenance` → `GENERAL` (0.50, 172), `Misc` → `GENERAL` (0.80, 176),
`Other` → `GENERAL` (0.50, 166). Two further labels sit at exactly 0.90 (`Vertical Transport`,
`cold`) and pass. Those are the right four to stop on — each is a genuinely vague label where a
reasonable person could disagree, which is precisely what `prompts/classify_categories.md` asks the
model to signal.

A second argument for the table is durability rather than governance: `write_seed()` opens the seed
with mode `"w"` and rewrites all 70 rows on every run. Git is the only version history this
dimension has, and the one human override survives only because nobody has re-run the agent since. A
Type 2 table makes that history an artefact of the system rather than a property of the commit log.

---

## 4. `dim_date` — day grain, month attribute

The month grain is not a proposal either. `gold.ops_scorecard` already groups on
`date_trunc('month', created_at)::date`, and `sql/gold.sql`'s WHY MONTH GRAIN note says why: month
is the **partition key** for the incremental aggregate this view becomes at scale.

```sql
SELECT min(created_at), max(created_at), count(DISTINCT created_at::date),
       count(DISTINCT date_trunc('month', created_at)),
       count(DISTINCT date_trunc('quarter', created_at)) FROM silver.tickets;
-- 2023-12-31 19:03:03 … 2025-06-29 21:58:59 · 547 days · 19 months · 7 quarters
```

**Recommendation: build `dim_date` at DAY grain with `month_start` as an attribute — not at month
grain.** Conflating the two is the common mistake: the partition key is a *column on the fact*,
while the dimension's grain is how finely you can ask questions. A day-grain dimension covering
2024–2033 is 3,653 rows against month grain's 120. Saving 3,533 rows is saving nothing, and it
permanently forecloses weekday-versus-weekend, holiday effects, and any fiscal calendar that does
not align to calendar months.

**Rejected: no `dim_date` at all** — the status quo, `date_trunc` at query time. Correct today and
free. Flip condition: the first question needing a calendar attribute the timestamp does not carry
(fiscal period, holiday, business-day count), or the first actual partition. Neither exists today.

### The NULL date is where the two house rules collide

```sql
SELECT count(*) FILTER (WHERE month IS NULL), sum(tickets_created) FILTER (WHERE month IS NULL)
FROM gold.ops_scorecard;   -- 3 rows, 9 tickets
```

§2's rule says *never a NULL foreign key*. `sql/gold.sql`'s NULL MONTH IS A REAL BUCKET note says
the opposite for this column and is right: a text column can carry an explicit `'MISSING'` label
without pretending to be a value, but **any DATE we invented would be indistinguishable from real
data in every chart it ever appeared in.**

Both rules hold at once under the standard resolution — **a sentinel member with a real surrogate
key and a NULL `full_date`:**

```sql
-- DESIGN ONLY. date_key is YYYYMMDD for real dates; -1 is "date not established".
INSERT INTO gold.dim_date (date_key, full_date, month_start, quarter_start, year,
                           day_of_week, is_weekend, label)
VALUES (-1, NULL, NULL, NULL, NULL, NULL, NULL, 'DATE NOT ESTABLISHED');
```

The fact's `date_key` is `NOT NULL` and always resolves, so the referential guarantee holds; no
fabricated date exists, so no chart can plot one. The residual trade is unchanged from what
`sql/gold.sql` already states: a downstream `WHERE full_date BETWEEN …` still drops those 9 tickets
silently, and the guard against that is not a column but the sum test in `gold.verify()` and
`tests/test_gold.py` — which survives the migration unchanged.

---

## 5. What the three business views become — and whether any number moves

The three views `gold.verify()` covers — `ops_scorecard`, `sla_performance`, `cost_by_building` —
are each already a conformed aggregate over this star. (`gold.pipeline_health` is not: it reads
`public.pipeline_runs`, not the fact, and no dimensional model touches it.) The skeleton makes it
concrete:

```sql
-- DESIGN ONLY — the star form of the view that exists today.
SELECT b.building,
       c.canonical   AS category,
       d.month_start AS month,
       count(*)      AS tickets_created,
       count(*) FILTER (WHERE f.status IN ('Resolved', 'Closed')) AS resolved_by_status,
       count(*) FILTER (WHERE f.is_resolved)                      AS resolved_by_evidence
       -- … the remaining nine columns are unchanged
FROM gold.fact_ticket f
JOIN gold.dim_building b ON b.building_key = f.building_key
JOIN gold.dim_category c ON c.category_key = f.category_key
JOIN gold.dim_date     d ON d.date_key     = f.created_date_key
WHERE NOT f.is_test_row
GROUP BY b.building, c.canonical, d.month_start;
```

The joins are `JOIN`, not `LEFT JOIN`, and that is the point of §2: with every unknown represented
as a real member, an inner join cannot drop a row. A `LEFT JOIN` here would be a confession that the
dimensions are incomplete. Note also that `created_date_key` is a *role* of `dim_date`, not a second
dimension — the fact carries `created_date_key` and `resolved_date_key`, and a report wanting both
aliases the same table twice. Worth naming because the alternative people reach for, a separate
`dim_resolved_date`, guarantees the two calendars drift the first time a fiscal period is added to
one of them.

| View | Star form | Rows today | Would the star change it? |
|---|---|---:|---|
| `ops_scorecard` | fact ⋈ building ⋈ category ⋈ date, at month | 3,150 (3,147 dated + 3 NULL-month) | **No.** Identical numbers. |
| `sla_performance` | fact ⋈ category ⋈ priority | 72 | **No.** |
| `cost_by_building` | fact ⋈ building ⋈ category | 191 | **No.** |

**Honest verdict: the star would not change a single number in any of the three today.** Everything
a dimension would supply — canonical names, unknown members, the month rollup — silver already
supplies inline, which is why the views read without a join in the first place. Anyone hoping the
star fixes something should stop here: it does not.

What it *would* change, in descending order of value:

1. **One definition instead of eight.** `grep -c "COALESCE(category, 'MISSING')" sql/gold.sql`
   returns 6 — once in each view's `SELECT` and once in each `GROUP BY` — and the matching
   `'UNMAPPED'` returns 2. In a star, `MISSING` is one row in `dim_category`, and a fourth business
   view added next month cannot get it wrong.
2. **Attributes with nowhere to live today.** A building's region, area or facilities owner; a
   category's trade, default vendor or escalation path; a date's fiscal period. Every one is a
   question a maintenance operation eventually asks, and none is in the source file. **This, not row
   count, is the real trigger** — see §7.
3. **Version stability for `dim_category`** (§3), the only place the current design can silently
   rewrite history.
4. **Referential integrity replaces a coverage assertion.** `gold.verify()`'s NULL-key half becomes
   a foreign key; its denominator half stays, because a wrong `WHERE` clause is still possible.

Cost: ~150 lines of DDL, a dimension load step in `run.py` (currently the entire DAG in one screen),
key resolution in the silver load, three view rewrites and their tests. A working day, against a
build with no correctness problem the star would fix.

---

## 6. Cross-source reconciliation — one source, so it cannot be shown

```sql
SELECT count(DISTINCT source_file), min(source_row), max(source_row) FROM bronze.raw_tickets;
-- 1 | 1 | 10280
```

**There is one input file. Reconciliation across sources cannot be demonstrated here, and this
document does not fake it.** Generating a second CSV to merge would demonstrate that a merge can be
written, not that this repository can reconcile sources — the interesting part of reconciliation is
disagreement between systems never designed to agree, and a synthetic second source is a system
designed to agree. The precedent is directly on point: 823 tickets claim to be duplicates of one
another, the claims were measured against a random-pair baseline, they corroborated *below* chance,
and **nothing was merged.**

What follows instead is the specification — what gets built on day one of source #2, in order.

### 6.1 The natural key generalises; the *entity* key does not exist

`(source_file, source_row)` is already a multi-source key. `source_file` is a real column, already
in bronze's and silver's primary key, and a second file changes no DDL, no grain and no test. That
dividend is why the rest of this section is short.

**What it does not give you is a cross-source entity key.** Two systems describing the same work
order produce two fact rows with two natural keys and nothing links them. So the first thing built
is not a merge — it is a match, in its own tables:

```
gold.dim_ticket            ticket_key (surrogate — the entity)
                           match_method  'exact_id' | 'probabilistic' | 'unmatched'
                           match_score   (NULL for exact), matched_at, matched_by
gold.bridge_ticket_source  ticket_key, source_file, source_row   -- one row per contributing line
```

`fact_ticket` gains `ticket_key` and **keeps its grain of one row per source line.** An unmatched
row gets its own `ticket_key` with `match_method = 'unmatched'` — §2's rule applied to entity
resolution: nothing is dropped for failing to match, and "we could not establish this" is a member
rather than a NULL.

Collapsing to one row per entity is deliberately not the default. It destroys the ability to say
which system said what, and the ticket count stops equalling the source-line count — the one
invariant this pipeline enforces three times over.

### 6.2 The conformed-dimension contract

- **`dim_category`.** `categories.CANONICAL` is a closed tuple enforced in three places — the
  prompt, the JSON schema's `enum`, and a Python check that drops out-of-enum replies before they
  can reach the seed (the off-enum drop in `categories.classify()`). Source B's vocabulary goes
  through the same agent into the same seed against the same closed set. **A label that cannot land
  on an existing canonical forces a canonical to be added, and that is a reviewed change to a
  committed file — never a runtime decision.** That sentence is the contract, and it costs nothing
  to state now because the enforcement already exists. (The tuple is 14 long and is *not* the same
  14 as §2's membership: it holds `MISLANDED`, which no row uses, and not `MISSING`, which gold
  introduces. The tuple is what the agent may *say*; the dimension is what exists.)
- **`dim_building`.** Not conformed and has no seed at all (§2). Source B's `Bldg 7` against source
  A's `Building 7` is the textbook dimension that *looks* conformed and is not — the join succeeds,
  two members appear, and every per-site total splits with nothing raising. This is the strongest
  argument for `seeds/building_map.csv`, and why it should exist *before* the second source.
- **`dim_priority`** conforms trivially: `PRIORITY_MAP` gains keys, the five-level `CHECK` is
  unchanged, and an unrecognised spelling routes to `UNMAPPED` with a flag — the existing behaviour
  on this file's `'???'` and `'null'`.
- **`dim_date`** is conformed by construction; a calendar is not source-specific.

### 6.3 Survivorship — per attribute, recorded, never a silent `COALESCE`

The rule is written per **attribute**, not per source, because the system of record differs by
field: finance owns cost, dispatch owns timestamps, the CMMS owns the category.

```
gold.survivorship_rule   attribute ('cost_usd' | 'created_at' | 'category' | …)
                         source_file (the winner for that attribute), precedence, rationale
```

Three rules go with it, each a restatement of something this repository already does:

1. **The winner is recorded on the fact** — `cost_usd_source` beside `cost_usd`. A `COALESCE` that
   silently takes the first non-null is exactly the "quietly repair" failure the pipeline exists to
   prevent: a plausible number with no way to ask where it came from.
2. **Disagreement is published, not resolved.** Where both sources supply a value and they differ,
   the count is a first-class metric — modelled on `ops_scorecard.disagreements`, which publishes
   both readings of resolution state and the gap rather than picking a winner.
3. **A probabilistic matcher is scored before it is trusted.** `analysis/duplicates.py` is already
   the right instrument: it tests a matching claim against a random-pair baseline, reports a minimum
   detectable effect, carries a positive control, and found its own failure mode (the verdict flips
   on sampling noise at a 2,000-pair baseline, now guarded). Any fuzzy cross-source match clears
   that bar before it is allowed to collapse two rows into one entity.

### 6.4 What would have to change in silver

Small, and worth listing precisely because it is small:

| Today | With a second source |
|---|---|
| `bronze.tickets` projects 13 known columns from one header shape | one projection view per source shape, all conforming to the same 13-column contract silver reads. The contract is already a view rather than a table, which is why this is a new view and not a schema change |
| `TIMESTAMP_FORMATS` — 7 formats, presented as global | per-source. These are facts about *this file*, not about time |
| `_BUILDING_SENTINELS`, `_TEST_CATEGORIES`, `_TEST_DESCRIPTIONS` | per-source. Source B's QA convention will not be `'DELETE ME'` |
| `MIN_CREATED_AT_PARSED = 10_200`, an absolute floor | per-source, or a *rate* instead of a count. The README already names this gap: ~40 comments hard-code counts from this one delivery |
| `PRIORITY_MAP` | shared and extended — genuinely conformed already |
| `(source_file, source_row)` grain | **unchanged** |
| the three grain checks and `gold.verify()` | **unchanged** |

**None of this is built, and none of it should be.** A survivorship engine with one source is
speculative complexity — the argument that kept incremental loading, dbt and materialised views out
of this repository. The flip condition is not a threshold, it is an event: the day a second
`source_file` appears in `bronze.raw_tickets`, §6.1–§6.4 become the work order.

---

## 7. What this costs, and what makes it urgent

**Today it is not urgent, and pretending otherwise would be the dishonesty §6 avoids.** One source
file, 10,280 rows, 10,259 of them business rows, 18 buildings, 14 category members, 6 priority
members, 19 months. Every dimension fits on a screen, joins to them are lookup joins, and README §3
already says so — *"at 21 buildings, 7 vendors and 12 categories these are lookup joins, not
dimensions"* — with `a star schema` listed under *What I deliberately did not build*. **This
document agrees with that decision.** Its purpose is to make the recommendation explicit and costed,
so not building it is a judgement on the record rather than an omission.

(Since this document measured them: the README's *21 buildings* is the distinct **raw** count in
`bronze.tickets.building`; after canonicalisation it is 18 members, 17 sites plus `UNKNOWN`. *7
vendors* is exact — 8 distinct `assigned_to` values, one blank on 3,122 rows. *12 categories* is the
one that undercounts: measured membership is 14. None of the three changes the README's conclusion,
which is why this is a footnote and not a correction.)

**Cost to build:** ~150 lines of DDL, a dimension-load step, key resolution in the silver load,
three view rewrites and their tests — roughly one working day. The `dim_category` Type 2 table and
the `category_raw` column are separable and worth about half of that on their own.

**The four conditions that flip it, in the order they are likely to arrive:**

1. **The first dimension attribute that is not in the source.** A building's region or facilities
   owner; a category's trade, default vendor or escalation path; a fiscal calendar. This is the real
   trigger and it has nothing to do with size — a lookup join becomes a dimension exactly when the
   dimension holds data the fact never carried. Today, zero such attributes exist.
2. **The first request to reproduce a report as it was published.** That is when `dim_category`'s
   Type 2 stops being a nicety and today's silent Type 1 (§3) becomes a defect. Cheapest to
   pre-empt, because `category_raw` is already recommended in README §3 for an unrelated reason.
3. **The second source.** Conformance is the reason star schemas exist, and §6 is the work order.
   `seeds/building_map.csv` should land before this, not after.
4. **~10M rows.** `sql/gold.sql` already declares this flip condition for materialising the views,
   and the aggregate table it names — *"keyed on (building, category, month)"* — is a star's fact
   aggregate under another name. The two decisions arrive together.

**Not flip conditions:** row count alone below ~10M, or a BI tool that "prefers a star". A tool that
wants a star can be handed three views shaped like one — that is a presentation problem, not a
modelling one, and building a star to satisfy it would buy a join and cost a load step.
