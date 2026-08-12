# The agents, the prompts, and how they are scored

The [README](../README.md) carries the assessment of each agent — what it does, sample input and
output, and whether it was worth it. This is the engineering underneath: how the prompts are built,
what the guardrails actually prevent, and what the eval harness can and cannot tell you.

---

## The shape of the whole thing

Both agents send a **summary or the distinct values — never the rows**. Output is a file a human
reviews and commits. Git is the cache; the pull request is the approval gate. `pipeline.run` never
imports `pipeline.agents`, and `tests/test_run.py` asserts that import graph, because a docstring is
not a constraint.

**Model: `google/gemma-4-26b-a4b-it:free` via OpenRouter. Free, deliberately.** Mapping 70 short
strings onto 11 categories is not a frontier-model task, and demonstrating that a small model
suffices is better cost thinking than reflexively reaching for the most capable option. Chosen by
testing, not by reading the model list — of the 15 free models OpenRouter offers, 5 advertise
structured-output support and only some honour it.

---

## Prompt engineering

Prompts live in [`prompts/*.md`](../prompts/), not in string literals — a prompt buried in Python is
hard to read and awkward to diff. Each has frontmatter with a `version` recorded in every run log, so
a change in output traces to a change in wording. Explanatory prose in the file is *not* sent to the
model; a test asserts that.

Guardrails that are **structural rather than requested** — the distinction matters, because a model
can decline a request:

- `canonical` is a **JSON-schema enum**, re-validated on receipt. Off-enum answers are recorded and
  dropped, never written to the seed.
- `action` is `Literal["FLAG","NULL","MAP"]` — **`DROP` and `DELETE` are not expressible.** A
  destructive proposal is unrepresentable, not merely rejected, and it is enforced at three layers:
  the prompt, the JSON schema, and `Action(value)` on parse.
- `why_it_matters` is mandatory and must cite a profile statistic. A rule without evidence is an
  opinion.
- Labels the model invents that were not in the input are ignored.

### A finding about the free tier

***"Supports structured outputs" in provider metadata means the parameter is accepted, not that the
output conforms.*** The first real run returned **0 of 31 rows with zero enum violations** — valid
JSON using the model's own field names (`value`/`category` instead of `raw_value`/`canonical`), so a
strict reader dropped every row and nothing looked broken.

Measured across free models on one prompt: `nemotron-3-super-120b` and `gemma-4-26b` honoured it;
`gpt-oss-20b` ignored it entirely. **The silent-zero failure mode is the part worth remembering**, and
it is why `coverage` is a first-class metric in the eval harness below rather than an afterthought.

### A truncated reply is not a malformed one

`llm.complete` sends an explicit `max_tokens` and raises on `finish_reason == "length"`, naming
truncation. Left unchecked, a reply cut off at the provider's undocumented default surfaces from
`extract_json` as *"no JSON found in reply"* — which reads like a prompt bug and sends the next
engineer to rewrite a prompt that was fine. The default of 4,096 is 3× the longest output either
agent has ever produced (1,348 completion tokens, the quality agent's 12 rules), and a test asserts
it clears twice that.

---

## The escape hatch that was never used

`MISLANDED` exists in the classification enum for values that are descriptions rather than
categories, and two qualify: `cold` and `pipe burst`. The model classified them `HVAC` and `PLUMBING`
— semantically defensible, but the data-quality signal is lost.

**Offering a model a refusal option does not make it take one.** Worth stating because the opposite
is widely assumed, and because it means `MISLANDED` currently has zero members in the data despite
being declared.

---

## Evaluating the prompt — `make eval`

**Read the caveat before the number.** This is a **regression harness first and an accuracy harness
second**, and it prints that on every run rather than burying it in a docstring. The golden set is
`tests/fixtures/category_golden.csv`, a frozen copy of `seeds/category_map.csv` — which *is this
agent's own output*, after a human reviewed it and overrode one row. So a score means "this prompt
still reproduces what we approved", not "this prompt is right". **A prompt that shares the model's
blind spots scores 100%.**

That said, it is the difference between changing a prompt on faith and changing it on evidence.
`make eval` runs offline in ~0.5s — no key, no network, so it runs in CI.

```
  baseline  (prompt v2, google/gemma-4-26b-a4b-it:free)
    accuracy         :  96.8%   (30 of 31)
    coverage         : 100.0%   answered / asked — the silent-zero detector
    format compliance: 100.0%   parsed without the _KEY_ALIASES rescue
    enum violations  : 0.0 per run
    cost             : 921 in / 770 out tokens, 42.8s
    confidence calibration — does 'below 0.9 means review me' work?
      below 0.9      : 4/4 correct   100.0%
      0.9 and above  : 26/27 correct  96.3%
    MISS: 'DELETE ME' -> UNKNOWN, golden says TEST
```

**Coverage is the metric that earns its place**, not accuracy. It is what catches the silent zero
described above — a reply that is valid JSON, parses cleanly, violates no enum, and yields zero
usable rows. Accuracy alone reports that as 0% and tells you nothing about why.

### The one real finding: confidence is not a review filter

The prompt instructs the model to set confidence below 0.9 on anything a reasonable person could
disagree about, so a human looks there first. The sub-0.9 answers were **4/4 correct**; the single
error arrived at **full confidence**.

The instruction works — it just marks debatable-but-correct values, which is not the same as marking
the wrong ones. Nothing short of scoring the split would have shown that, and no amount of reading
the prompt would have.

This finding is also why the human-in-the-loop confidence gate in `transform.load_category_map` is
written the way it is: the floor decides **who has to look**, not what the mapping is. The four
sub-floor rows in the committed seed carry a countersignature citing this measurement, so the gate is
enforced and today withholds nothing. The flip condition is in the code — re-measure on a second
delivery or on independently produced labels, and either the floor earns the right to withhold
outright, or it should be deleted.

### Two limits that bound what the numbers mean

- **The offline tape is reconstructed, not captured.** The original run committed its output and a
  summary but never the raw reply, so `--reconstruct` rebuilds the reply from the golden CSV (the
  file's own `_PROVENANCE` header lists field by field what is a record and what is an inference).
  Offline accuracy of 30/31 is therefore close to true by construction — the miss survives only
  because the human left `HUMAN OVERRIDE: model said UNKNOWN` in the reason column. What the offline
  run genuinely exercises is the parse path, coverage, format compliance, and that the harness still
  catches the planted miss. `make eval-live` is what produces numbers about a *model*.
- **There is no v1 to A/B against** — the prompt arrived at v2. So the experiment is ablation instead,
  which tests the specific claims the prompt makes about itself:
  `classify_categories_ablation_no_escape_hatches.md` and `..._no_confidence.md` each remove exactly
  one element v2 says is load-bearing. **Neither has been run** — they need a key, and `make eval`
  reports them as `NOT SCORED: no recorded reply`, never as 0%, because an unrun variant reported as
  a low score would be a lie about the prompt.

### The replay seam

`agents/cassette.py` is opt-in in **both** directions: a replay *cannot* reach `urlopen` rather than
merely preferring the tape, and a stale `LLM_CASSETTE` in a shell cannot quietly serve recorded
answers to what was meant to be a live run. An edited prompt is a loud miss, not a stale answer —
which is the property the whole harness rests on.

---

## What the agents have cost

`make agent-cost` loads the committed artefacts under `agent_output/` into `public.agent_runs` and
aggregates them. It is a loader over committed files rather than instrumentation inside the agent
modules, because those files already carry the numbers and the loader needs no key.

Its limitation is stated rather than discovered: **an agent run whose artefact was never committed is
invisible to the table.** Closing that means having the agents append to a never-overwritten
`runs.jsonl`.

There is **no currency anywhere** — no column, and no flag to render one. An earlier version took
`--price-in`, `--price-out` and `--price-source` and printed a USD column; it was deleted unused,
because no rate is committed in this repo and every artefact names a `:free` model. The only
defensible dollar figure today is `$0.00`, which is indistinguishable from "we do not know the rate".
Tokens and seconds are what is stored; multiply them by a rate the day there is one to multiply by.

---

## Agents that were declined

**(a) Schema inference.** 13 columns whose types were known after 20 minutes of profiling, and its
genuinely interesting half — drift detection — was built deterministically in 20 lines that cannot
hallucinate.

**(d) Gold design.** The marts are shaped by *our* cleaning decisions. An agent given only the schema
would propose "resolution rate by month" computed from `status`, which is wrong on 43.9% of rows.

**Priority normalisation.** Built the LLM version first to be fair to it: ~200× slower, costs money,
and on one retry returned `"Urgent"` — outside the enum. The failure mode matters more than the cost;
a re-run that silently changes a ticket's priority is a data-integrity bug, not a quality issue.

**The governing rule: if the domain is closed and small enough to enumerate by hand, code wins. The
model touches only unbounded free text.**
