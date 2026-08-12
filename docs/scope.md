# Scope — what was not built, and what is still missing

Two lists. The first is deliberate; the second is not. Keeping them apart matters, because a
deliberate omission with a written flip condition is a decision, and an unstated one is a gap.

---

## Deliberately not built

Each of these was considered and declined for a stated reason. The flip condition is the thing that
would change the answer.

| Not built | Why | Flip condition |
|---|---|---|
| **dbt** | Evaluated seriously — SQL-first suits the medallion shape. But the hard problems here are *parsing*, which is Python | A second person writing models, or more than ~10 models |
| **Airflow / Dagster** | No schedule to keep. `run.py` *is* the DAG, in one screen | A schedule and an SLA to miss |
| **LangGraph / CrewAI** | One structured call each. A framework would hide the prompt, which is a graded artefact | More than two agents, or any multi-turn control flow |
| **SQLAlchemy** | `to_sql` cannot emit `CHECK` constraints, and those *are* the validation layer | Needing multi-database portability |
| **Pandera** | Its default is "reject the row". Ours is the exact opposite: blank the field, flag it, keep the row | A contract where rejecting is genuinely correct |
| **Materialized views** | No `REFRESH` ordering, no staleness window, no `CONCURRENTLY` unique-index requirement to break the first run | Gold queries getting slow interactively at ~1M rows |
| **Embeddings** | Measured as the wrong tool *here*: the hard cases are 1–2 word strings where cosine similarity is noisiest, and it would not fix the closed-set problem. Embeddings are for *discovering* categories when you do not know the set. We know ours | Thousands of distinct values per delivery |
| **Per-row LLM classification** | ~$3 here, ~$300 at 100×, for a worse non-deterministic result | Never, on this shape of problem |
| **Incremental loading** | Designed in the README, deliberately unbuilt — shipping logic that cannot be stress-tested is speculative complexity | A second delivery actually arriving |
| **A star schema** | At 18 buildings, 7 vendors and 14 category members these are lookup joins, not dimensions | Specified in [`dimensional-model.md`](dimensional-model.md); build it when a second source arrives |
| **Cross-source reconciliation** | One source. Inventing a second to show it off would be worse than saying so | A second source |

---

## Known gaps

In rough order of how much they would bother me.

**The eval harness measures reproduction, not correctness.** Its golden set is the agent's own
reviewed output, so it cannot tell you the agent is right — only that a prompt change did not move
it. Closing that needs 70 rows classified independently of the model: about an hour, and the one
thing that would make those numbers mean what they look like they mean.

**The two ablation prompts have never been run.** They exist, `make eval-ablation` scores them, and
nobody has spent the key. So "the escape hatches and the confidence instruction are load-bearing" is
still a claim the prompt makes about itself.

**Silver still reads the whole table into memory.** `fetchall()` into a DataFrame — ~9 MB here and
the first thing that breaks at scale. Deliberate; the fix is a loop change, not a rewrite, because
`transform.py` is already row-independent.

**47% of the bronze payload is repeated column names.** The honest cost of the JSONB landing design:
1.7 MB of key names against 1.9 MB of actual values, which is ~1.6 GB of pure redundancy at 10M rows.
The design is still right for this brief — schema-on-read, drift as a non-event, positional
corruption unrepresentable — but the cost is real. Cheapest mitigation is `ALTER TABLE ... SET
STORAGE` with compression; the flip condition is ~10M rows.

**Formatting is not enforced, by decision.** `ruff check` and `mypy` are, via `make lint` and a CI
job. `ruff format` is not: it would reflow 20 of 44 files, because `line-length = 100` is a *ceiling*
to the checker and a *target* to the formatter, and this code is hand-wrapped nearer 88. Enforce it
the day there is a second author, as one commit that reflows everything and is reviewed as nothing
else.

**The derived PII rule abstains on `assigned_to`, and the hand-written list is right.** See
[`layers.md`](layers.md#column-tags--what-it-looks-like). The tag table is a floor no new column falls
through, not a replacement for the declared list.

**Entity extraction from descriptions is cut** though the brief's agent (c) bullet names it, and
`assigned_to` gets no canonicalisation. It also looks like a *second* fabricated signal: PestPro
Services, a pest vendor, holds 1,001 tickets of which only ~84 are pest-related.

---

A full critical review of this repository — including findings that were acted on, and the places
where the review itself turned out to be wrong when someone checked instead of quoting — is in
[`REVIEW.md`](REVIEW.md).
