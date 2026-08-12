# Demo script — 10 minutes

Ordered by **impact on the listener**, not by pipeline order. Every command below is
timed from a real run on a laptop; nothing here takes longer than 3 seconds except
the test suite, which takes 11.

**Nothing in this script needs an API key.** That is itself the first point you make.

---

## Pre-flight — do this before they join

```bash
docker compose up -d --wait     # ~5s
make run                        # warm the caches; also proves it works
make lint                       # warm mypy's cache, or step 5 stalls for 3s
uv run python -m analysis.duplicates >/dev/null   # warm pandas' import
```

Have two terminals: one for commands, one with `README.md` open. Know where
`docs/REVIEW.md` is — you may want it for the last question.

---

## 1 · One command, no credentials (30 seconds)

```bash
make run
```

> "One command. 2 seconds, 10,280 rows, three business views. No API key, no network
> call — and that's enforced, not promised: a test asserts the pipeline can't even
> *import* the module that talks to a model."

Point at four things on screen:

- `inserted=0 already_present=10280` — **idempotent**, and CI asserts it by running twice
- `flagged=8161 clean=2119` — 79% of rows have a problem and **all 10,280 survived**
- `grain gate: bronze 10,280 == silver 10,280 OK` — if this differs, gold is not rebuilt
- `total: 2.09s`

> "The rule the whole thing rests on: a bad field is blanked and named, and the row
> survives. Nothing is ever dropped."

---

## 2 · The finding the project exists for (2 minutes)

This is your strongest material. Lead with the trap.

```bash
uv run python -m analysis.duplicates       # 2.2s
```

> "823 tickets say 'Duplicate of ticket #N'. Every pointer resolves to a real ticket.
> That looks like a mandate to merge 8% of the dataset."

Then the turn:

> "It isn't. Resolvability only proves the generator picked a valid number. Two
> signals land *below* chance. And the analysis reproduces the generator: for 801 of
> 823, the target is the child's own ticket number minus a uniform draw from 1 to 50 —
> a rule that reads **no field of the ticket**. 414 of them point at a ticket created
> *later* than the one citing it."

Land it:

> "So silver flags the claim and keeps the row. Merging would have deleted 823 rows on
> evidence that measures as noise — and the deleted rows are the only evidence the
> merge was wrong."

If they look interested, one more: *"the analysis also found its own failure mode — at
a 2,000-pair baseline the verdict flips to 'corroborated' on sampling noise. It's
guarded with a minimum baseline size and printed confidence intervals."*

---

## 3 · Honest agent assessment (2 minutes)

> "Two of the brief's agents got built. One earned its place. One cost me time. Both
> numbers are in the README."

**The one that worked** — show the split, don't just claim it:

```bash
make agents-dry        # 0.6s, no key
```

> "The deterministic rule runs *first* and takes 39 of 70 labels. Only the 31 that
> need world knowledge — six different spellings of HVAC — reach a model. I can only
> claim the agent earned its place *because I wrote the boring rule first and measured
> what it deleted*. Saving: 15–20 minutes, and I still reviewed all 31 by hand."

**The one that didn't:**

> "The data-quality agent returned 12 rules. Nine were already implemented, two were
> *wrong*, zero were new. Net minus 25 to 30 minutes. One of the wrong ones would have
> left `-1` live in a column that gets summed — a regression dressed as a rule."

Then the punchline that ties the whole design together:

```bash
make eval              # 0.5s, replays a committed cassette
```

> "And it's scored, offline, in CI. The finding nobody expected: **confidence is not a
> review filter.** The prompt asks the model to drop below 0.9 on anything debatable so
> a human looks there. The sub-0.9 answers were 4 for 4 correct — the single error
> arrived at *full* confidence. That's why nothing an agent proposes is ever applied
> automatically."

---

## 4 · The part that is actually agentic (2 minutes)

Set up a delivery that changed. **Scratch database**, so nothing you demo breaks anything:

```bash
docker exec turgon-postgres psql -U turgon -d postgres -c \
  "DROP DATABASE IF EXISTS tickets_demo; CREATE DATABASE tickets_demo OWNER turgon;"
export DATABASE_URL='postgresql://turgon:turgon@localhost:5434/tickets_demo?options=-c%20lock_timeout%3D15s'
mkdir -p /tmp/demo && make ingest >/dev/null      # baseline

uv run python -c "
import csv, pathlib, random
rng = random.Random(5)
rows = list(csv.DictReader(open('data/raw_tickets.csv', newline='', encoding='utf-8')))
for r in rows:
    if r['cost'] and rng.random() < 0.35: r['cost'] = 'PENDING'
out = pathlib.Path('/tmp/demo/drift.csv')
with out.open('w', newline='', encoding='utf-8') as fh:
    w = csv.DictWriter(fh, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
"
TURGON_DATA_FILE=/tmp/demo/drift.csv make ingest
```

> "A second delivery arrives. Costs now say `PENDING` — a sentinel the cleaning rules
> have never heard of. One command: it loads, then tells me what a fixed rule can't
> settle."

```
  drift — cost_invalid: 3828 -> 9928 rows, 37.24% -> 48.29%, +29.7% relative
  Investigating 1 drift(s) ...
```

Then show what the agent is given:

```bash
make triage-dry        # 0.8s, no key
```

> "That's the honest limit of a threshold — it can tell you a share moved, never why.
> The triage agent is handed four read-only queries and **chooses** which to run, feeds
> each answer into its next decision, and remembers its verdicts across runs. Tools, a
> loop, and memory — that's what separates it from a prompt. Look: `PENDING | 1499`,
> right at the top of the evidence."

If asked whether it fixes it:

> "No. It writes a proposed patch and stops. Two of twelve proposals were wrong — 17%
> is fine for advice and disqualifying for an automatic write to a warehouse."

**Reset before moving on:** `unset DATABASE_URL`

---

## 5 · Correctness, under attack (2 minutes)

```bash
make lint              # 3s — ruff + mypy, and it gates complexity, not just style
make test              # 11s — 543 tests, no database needed
```

> "543 of the tests need no database at all. But the number I'd actually point at is
> five: five real bugs, found by two suites that ask questions the other 790 can't."

> "I fuzzed it with 26 hostile CSVs. `1e309` in a cost column — Python parses that as
> infinity — was accepted as valid, handed to Postgres, and **aborted the entire load**.
> One row destroying 10,280 good ones. And the flag that exists to catch exactly that
> never fired, because the parser had already declared the value fine."

> "Then an accuracy test: I generate a delivery where I know the right answer by
> construction, and check gold against arithmetic done outside the code. It found a
> rule that counted **any unrecognised resolution note as 'resolved'** — silently
> inflating the headline number the pipeline exists to publish honestly. No regression
> test could ever have caught that: the bug predated every number they pin."

---

## 6 · Scale, measured not guessed (1 minute)

> "100× the rows gave 2.1× the categories — I measured the curve rather than assuming
> it. So agent cost is effectively flat at a million rows: still one call."

> "And I tested it: a generated 50,000-row delivery lands beside the original, 60,280
> rows, grain gate holds, about 7 seconds. What breaks first is silver reading the whole
> table into memory — 9 MB here, ~0.9 GB at 100×. That's a loop change, not a rewrite,
> and it's documented as still open rather than quietly fixed."

---

## Close

> "The thread through all of it: every number in the README was measured, and where the
> answer was unflattering it's still in there. The data-quality agent is reported as net
> negative. Two scale walls are open with written flip conditions. The eval harness says
> on every run that it measures reproduction rather than correctness."

---

## The four questions you will get

**"Why isn't the agent inside the pipeline?"**
> Determinism. `make run` makes zero network calls by construction and a test asserts the
> import graph. An LLM in the nightly load makes every run un-replayable and turns a
> vendor outage into a warehouse outage. Detection runs every time and is free;
> classification is a keyed, human-reviewed step that only costs anything when the
> vocabulary actually grew.

**"How is this agentic, then?"**
> Two of the three are single structured calls — I say so in the README rather than
> letting the name imply otherwise. The third has tools it chooses between, a loop, and
> memory in a table. That's the one that earns the word.

**"What would you change?"**
> Domain knowledge is per-source configuration wearing the costume of code constants.
> I proved it: a different tenant's CSV ran end to end with 100% of rows flagged, because
> three lookup tables were tuned to one file. I'd make the contract a versioned artefact
> per source and let the pipeline be generic.

**"What's over-built?"**
> The token-accounting loader is 687 lines to aggregate three JSON files, and the
> column-tagging stage produces rows nothing reads — I moved it out of the default run
> for that reason. Both are in `docs/scope.md` under known gaps rather than being
> defended.

---

## If something breaks

| Symptom | Do this |
|---|---|
| `make run` can't connect | `docker compose up -d --wait`, then retry |
| `make ingest` prints `Error 2` | **Not a failure.** Exit 2 means a human owes the pipeline something. Read the report above the make line |
| A demo left the database dirty | `unset DATABASE_URL && make clean && make up && make run` |
| The suite goes red after step 4 | You loaded a demo delivery into the canonical database. Same reset as above |
| Anything at all fails live | Say so, then open `docs/MANUAL-TEST.md` — every command in it is pasted from a real run |
