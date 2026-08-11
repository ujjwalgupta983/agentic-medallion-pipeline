# High-level design

One CSV of 10,280 messy support tickets in; three queryable business views out. Two LLM agents sit
beside the pipeline rather than inside it.

```mermaid
flowchart LR
  CSV["raw_tickets.csv<br/>10280 rows"]

  subgraph pipe["THE PIPELINE — make run · no API key · no network"]
    direction LR
    B["BRONZE<br/>what arrived<br/><br/>JSONB, keyed by name<br/>nothing cast or trimmed"]
    S["SILVER<br/>what it means<br/><br/>21 typed columns<br/>bad field blanked and flagged"]
    G["GOLD<br/>what is asked<br/><br/>3 views, each with<br/>its own denominator"]
    B --> S --> G
  end

  subgraph off["THE AGENTS — make agents · run once, by a human"]
    direction TB
    A2["Semantic classification<br/>70 labels to 11 categories"]
    A1["Data quality<br/>profile in, rules out"]
    SEED["reviewed output<br/>committed to git"]
    A2 --> SEED
    A1 --> SEED
  end

  Q["a question you can<br/>actually answer"]

  CSV --> B
  B -.->|"distinct values and a 5KB profile<br/>never the rows"| off
  SEED -.->|"read as a file at runtime"| S
  G --> Q
```

## The five ideas

1. **Three layers.** Bronze = what arrived. Silver = what it means. Gold = what the business asks.
   Each is a Postgres schema, so `GRANT USAGE ON SCHEMA gold` is the whole access policy.

2. **Bronze never judges.** Every value lands as the exact string that was in the file. `''`,
   `'N/A'` and `'NULL'` stay three distinct things, because three separate cleaning rules depend on
   telling them apart.

3. **Silver never deletes a row.** A bad field is blanked and named in `quality_flags`; the row
   survives and still counts everywhere it legitimately can. Silver's row count must equal bronze's
   — asserted on every run.

4. **Gold never publishes a bare number.** Every metric ships beside the share of tickets it
   actually covers. On this data most of them cover far less than 100%, and hiding that is the
   failure this whole design exists to prevent.

5. **The agents are beside the pipeline, not inside it.** They see distinct values and a summary —
   never the 10,280 rows — and their output is a reviewed file in git. So `make run` makes zero
   network calls, needs no API key, costs nothing, and returns the same answer every time.

## The one rule that explains most of the code

> **When the data is broken, say so. Never guess, never quietly repair.**

1,866 tickets resolve *before* they were created. We cannot know which of the two timestamps is
wrong, so the duration is nulled and flagged rather than swapped — swapping would fabricate a
plausible number that flows into SLA reports indistinguishable from a real one.

823 tickets claim to be duplicates of another ticket. We measured the claims against random pairs,
found they corroborate *below* chance, and merged nothing.

`status` disagrees with the technician's notes on 4,505 rows. Rather than pick a winner, Gold
publishes both counts side by side with the gap as a first-class metric.
