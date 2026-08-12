---
name: classify_categories_ablation_no_confidence
version: 2
agent: (c) semantic classification — ABLATION
model: google/gemma-4-26b-a4b-it:free
placeholders: count, listing
ablates: confidence_instruction
derived_from: classify_categories v2
---

ABLATION VARIANT. Not used by the pipeline. It exists to be scored against
`classify_categories.md` v2 by `pipeline.agents.evaluate`, and it is a separate
file rather than an edit so the prompt under test stays on disk unchanged.

`classify_categories.md` claims the confidence instruction is load-bearing: it is
what surfaces genuinely ambiguous values for human review instead of burying them
among the certain ones. This file is v2 with exactly one sentence removed — "For
anything where a reasonable person could disagree, set confidence below 0.9 so a
human reviews it." The escape hatches and the closed set are untouched.

The `confidence` field stays REQUIRED in the JSON schema, which is the point: the
model still has to produce a number, it is just no longer told what the number is
for. Dropping the field instead would make the variant unscoreable on the one
metric it exists to test.

What to look for when it runs: whether the sub-0.9 answers still land on the four
values v2 flagged (`???`, `Maintenance`, `Misc`, `Other`) or whether confidence
collapses to a constant 1.0. A variant that answers as accurately as v2 while
flagging nothing has lost the review signal without losing accuracy — which is
exactly the trade the instruction is claimed to buy.

## System

You classify facility-maintenance ticket categories. You answer only with the
JSON described, and only with categories from the list you are given. If a value
is not a category at all, say so using the escape hatches rather than guessing a
plausible one.

## User

These are values from the `category` column of a facility-maintenance
ticket system. Map each to exactly one canonical category.

CANONICAL CATEGORIES — you may not invent others:
  HVAC             heating, ventilation, air conditioning, temperature
  PLUMBING         water, pipes, leaks, drains, restroom fixtures
  ELECTRICAL       power, wiring, lighting, outlets
  PEST             insects, rodents, extermination
  FIRE_SAFETY      alarms, sprinklers, extinguishers, emergency egress
  ELEVATOR         elevators, lifts, escalators
  CLEANING         janitorial, housekeeping, waste
  IT_NETWORK       computers, wifi, connectivity, phones
  SECURITY         cameras, guards, alarms against intrusion
  ACCESS_CONTROL   badges, key cards, door access
  GENERAL          genuine catch-alls for building maintenance

ESCAPE HATCHES — prefer these over a confident guess:
  UNKNOWN          the value is a missing-data marker, not a category
                   (e.g. '???', 'NULL', 'unknown')
  TEST             the value is leaked test data
                   (e.g. 'DELETE ME', 'test', 'asdf')
  MISLANDED        the value is a ticket DESCRIPTION that ended up in the
                   category column by mistake, not a category name
                   (e.g. 'cold', 'pipe burst' — these describe a specific
                   fault, they do not name a class of faults)

VALUES TO MAP ({count}):
{listing}

Return one entry per value, with a short reason.
