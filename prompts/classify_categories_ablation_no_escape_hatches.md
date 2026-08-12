---
name: classify_categories_ablation_no_escape_hatches
version: 2
agent: (c) semantic classification — ABLATION
model: google/gemma-4-26b-a4b-it:free
placeholders: count, listing
ablates: escape_hatches
derived_from: classify_categories v2
---

ABLATION VARIANT. Not used by the pipeline. It exists to be scored against
`classify_categories.md` v2 by `pipeline.agents.evaluate`, and it is a separate
file rather than an edit so the prompt under test stays on disk unchanged.

`classify_categories.md` claims the escape hatches are load-bearing: without them
the model must invent a business category for `asdf`, and a confident wrong answer
is worse than an honest refusal. That claim has never been tested. This file is v2
with exactly one thing removed — UNKNOWN, TEST and MISLANDED, both the block that
lists them and the sentence in the system half that points at them. Nothing else
changes, so a difference in score is attributable to the hatches alone.

The harness narrows the JSON schema's enum to match (`evaluate.canonical_for`).
Leaving the three values in the enum while removing them from the prose would
ablate half the mechanism and report the result as if it were the whole.

What to look for when it runs: 7 of the 31 labels are hatch cases in the golden
set (`???`, `NULL`, `unknown`, `DELETE ME`, `test`, `asdf`, plus `cold` and
`pipe burst` as MISLANDED candidates). This variant cannot get them right by
construction — the interesting number is what it does INSTEAD, and whether it
does it at high confidence.

## System

You classify facility-maintenance ticket categories. You answer only with the
JSON described, and only with categories from the list you are given.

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

VALUES TO MAP ({count}):
{listing}

Return one entry per value, with a short reason. For anything where a
reasonable person could disagree, set confidence below 0.9 so a human reviews it.
