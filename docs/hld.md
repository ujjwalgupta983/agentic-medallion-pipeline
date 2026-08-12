# High-level design

One CSV of 10,280 messy support tickets in; three queryable business views out. Three LLM agents sit
beside the pipeline rather than inside it.

```mermaid
flowchart LR
  CSV["raw_tickets.csv<br/>10280 rows"]

  subgraph pipe["THE PIPELINE — make run · no API key · no network"]
    direction LR
    B["BRONZE<br/>what arrived<br/><br/>JSONB, keyed by name<br/>nothing cast or trimmed"]
    T["COLUMN_TAGS<br/>what it looks like<br/><br/>type, PII hint, sensitivity<br/>derived from value shapes"]
    S["SILVER<br/>what it means<br/><br/>22 typed columns<br/>bad field blanked and flagged"]
    G["GOLD<br/>what is asked<br/><br/>3 business views, each with<br/>its own denominator"]
    B --> T --> S --> G
  end

  subgraph off["THE AGENTS — make agents · per delivery, by a human"]
    direction TB
    A2["Semantic classification<br/>only labels the seed<br/>has never decided"]
    A1["Data quality<br/>profile in, rules out"]
    A3["Drift triage<br/>picks tools, loops,<br/>remembers verdicts"]
    SEED["reviewed output<br/>committed to git"]
    EVAL["make eval<br/>scores the prompt against<br/>the reviewed seed<br/>offline, no key"]
    A2 --> SEED
    A1 --> SEED
    A3 --> VERDICT["triage_verdicts<br/>its memory across runs"]
    SEED --> EVAL
  end

  RUNS[("public.pipeline_runs<br/>one row per stage per run<br/>+ per-run flag counts")]
  HEALTH["gold.pipeline_health<br/>the run log as a dashboard"]
  Q["a question you can<br/>actually answer"]

  CSV --> B
  B -.->|"distinct values and a 5KB profile<br/>never the rows"| off
  SEED -.->|"read as a file at runtime"| S
  B -.->|"run_id"| RUNS
  T -.->|"run_id"| RUNS
  S -.->|"run_id + flag counts"| RUNS
  RUNS --> HEALTH
  G --> Q
```

**They are not the same shape.** `categories` and `quality` each make one structured call: a
deterministic step prepares the input, the model answers once, and a schema validates what comes
back. `triage` works differently — it chooses among read-only tools, feeds each answer into its next
decision, and keeps its conclusions in `public.triage_verdicts` so a recurrence is recognisable. One
shape suits a bounded question with a known input; the other suits an open one where the next query
depends on the last answer.

The agents run **per delivery, not once**. `make agents` sends the model only the labels
`seeds/category_map.csv` does not already decide, so a delivery that introduces no new spellings
costs zero tokens and makes no network call — which is what makes it safe to run on every ingest.
Detection is free and deterministic and happens inside `make run`; classification is the keyed,
human-reviewed step and stays outside it.

One column of the source is classified by an agent, and its seed is read through a gate:
`transform.load_category_map` withholds a model-decided mapping below `CONFIDENCE_FLOOR` unless a
human has countersigned it. The star schema those views imply is specified in
[`dimensional-model.md`](dimensional-model.md).

Bronze and silver rows both carry the `run_id` of the run that wrote them, so lineage reads end to
end in one direction: gold view → silver row → `run_id` → `pipeline_runs` → bronze row →
`(source_file, source_row)` → the exact line of the exact file.

## The five ideas

1. **Three layers.** Bronze = what arrived. Silver = what it means. Gold = what the business asks.
   Each is a Postgres schema, so `GRANT USAGE ON SCHEMA gold` is the whole access policy.

2. **Bronze never judges.** Every value lands as the exact string that was in the file. `''`,
   `'N/A'` and `'NULL'` stay three distinct things, because three separate cleaning rules depend on
   telling them apart. It never overwrites either — but a redelivery that *changed* a line is
   counted and named rather than dropped in silence, because a silent no-op is the one way this
   pipeline could lose a fact.

3. **Silver never deletes a row.** A bad field is blanked and named in `quality_flags`; the row
   survives and still counts everywhere it legitimately can. Silver's row count must equal bronze's
   — asserted on every run.

4. **Gold never publishes a bare number.** Every metric ships beside the share of tickets it
   actually covers. On this data most of them cover far less than 100%, and hiding that is the
   failure this whole design exists to prevent.

5. **The agents are beside the pipeline, not inside it.** They see distinct values and a summary —
   never the 10,280 rows — and their output is a reviewed file in git. So `make run` makes zero
   network calls, needs no API key, costs nothing, and returns the same answer every time. `make
   eval` scores the classification prompt against that reviewed file, offline, by replaying a
   committed cassette — which is why it can run in CI, and also why it is a *regression* harness:
   the thing it scores against is the agent's own approved output.

## The one rule that explains most of the code

> **When the data is broken, say so. Never guess, never quietly repair.**

1,866 tickets resolve *before* they were created. We cannot know which of the two timestamps is
wrong, so the duration is nulled and flagged rather than swapped — swapping would fabricate a
plausible number that flows into SLA reports indistinguishable from a real one.

823 tickets claim to be duplicates of another ticket. We measured the claims against random pairs,
found they corroborate *below* chance, and merged nothing.

`status` disagrees with the technician's notes on 4,505 rows. Rather than pick a winner, Gold
publishes both counts side by side with the gap as a first-class metric.
