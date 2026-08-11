---
name: classify_categories
version: 2
agent: (c) semantic classification
model: google/gemma-4-26b-a4b-it:free
placeholders: count, listing
---

Prompts live here rather than inside the Python so they can be read, diffed and
edited without touching code. `version` is bumped on every wording change — the
run log records which version produced a given seed file, so a change in output
can be traced to a change in prompt.

Two things in this prompt are load-bearing and should not be removed casually:

- **The escape hatches.** Without them the model must invent a business category
  for `asdf`, and a confident wrong answer is worse than an honest refusal.
- **The confidence instruction.** It is what surfaces the genuinely ambiguous
  values for human review instead of burying them among the certain ones.

Measured on v2: 31 of 31 answered, 30 kept, 1 human override. See
`agent_output/classification_run.json` for the current run.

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

Return one entry per value, with a short reason. For anything where a
reasonable person could disagree, set confidence below 0.9 so a human reviews it.
