# Eval fixtures — what is measured, and what it is worth

## `category_golden.csv`

A byte copy of `seeds/category_map.csv` as it stood after the run recorded in
`agent_output/classification_run.json` and the human review that followed it:
70 rows, **39 decided by code, 30 by the model, 1 by a human**.

It is frozen here on purpose. The seed is a live artefact — re-running the agent
overwrites it — so scoring against the seed itself would compare a run to
itself. Scoring against this copy compares a run to the version a human approved.

**The golden set is the agent's own output.** That is the honest description of
it, and it bounds every number derived from it: accuracy here means "reproduces
what we approved", not "is correct". A prompt that shares the model's blind spots
scores 100%. `pipeline.agents.evaluate` is therefore a regression harness first
and an accuracy harness second, and it prints that on every run.

The single `decided_by = human` row is the most valuable one in the file.
`classification_run.json` records that the model answered 31 of 31; the seed
holds 30 model rows and 1 human row, so a human corrected exactly one model
answer — `DELETE ME`, which the model called `UNKNOWN` and a human called `TEST`.
That row is the only case in the file where model output and ground truth
genuinely differ, and it is why a correct harness scores 30/31 rather than 31/31.

## `cassettes/classify_categories_v2_reconstructed.json`

**Reconstructed from committed output. Not captured from the wire.** The file
repeats this in a `_PROVENANCE` header, which lists field by field what is a
record and what is an inference. In short:

- real: the 31 raw values, and 30 of the 31 canonicals, confidences and reasons,
  taken verbatim from the golden CSV
- real: the token counts and latency, from the run summary — they describe the
  whole run rather than this exact byte sequence
- not real: the JSON formatting, and the overridden row's reason and confidence

Rebuild it with `uv run python -m pipeline.agents.evaluate --reconstruct`.

Why reconstruct at all: the original run committed its output and a summary but
never the raw reply, and a harness that cannot run in CI without an API key does
not run. The reconstruction supports the regression claim — does this prompt
still parse, still cover all 31 labels, still land on the approved answers — and
it cannot support a claim about what the model said character by character.

## `cassettes/classify_categories_live.json`

Not committed until someone runs `make eval-live` with a key. That file *is* a
real transcript, and the filename is the difference.
