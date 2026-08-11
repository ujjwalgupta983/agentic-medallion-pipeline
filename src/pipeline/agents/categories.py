"""Agent (c) — semantic classification of the `category` column.

The column holds 70 distinct labels for roughly eleven real things. Until they
are collapsed, `GROUP BY category` returns 70 rows and answers nothing: 1,059
pest-control tickets are split four ways across Pest, Exterminator, pest control
and Pest Control.

THE POINT OF THIS FILE IS THE SPLIT, NOT THE MAPPING.

A deterministic rule runs first and takes every label it can decide by identity
alone — where the canonical concept's own name appears in the label, modulo case
and punctuation. `HVAC` / `hvac` / `HVAC System` are one word typed three ways,
and a model adds nothing there but latency, cost and non-determinism.

Only what survives that rule reaches the model, and those are the ones that need
world knowledge no string comparison contains:

    Exterminator        -> PEST            nothing in the letters says so
    Vertical Transport  -> ELEVATOR        industry term
    Sprinkler           -> FIRE_SAFETY     a plumbing word, a fire meaning
    Janitorial          -> CLEANING
    Badge/Access        -> ACCESS_CONTROL

Reporting "the agent earned its place on N of 70" is a far stronger claim than
"the agent mapped 70 labels", and it is only available if the boring rule is
written first. The same move already paid once: the deterministic swap-repair in
transform.py shrank this agent's input from 115 labels to 70 before it ran.
"""

from __future__ import annotations

import csv
import json
import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

from pipeline.agents import llm
from pipeline.config import ROOT

log = logging.getLogger(__name__)

SEED_FILE = ROOT / "seeds" / "category_map.csv"
RUN_LOG = ROOT / "agent_output" / "classification_run.json"

# The closed set. A label must land on exactly one of these.
CANONICAL: tuple[str, ...] = (
    "HVAC",
    "PLUMBING",
    "ELECTRICAL",
    "PEST",
    "FIRE_SAFETY",
    "ELEVATOR",
    "CLEANING",
    "IT_NETWORK",
    "SECURITY",
    "ACCESS_CONTROL",
    "GENERAL",
    # Escape hatches. Without them the model is forced to guess a business
    # category for a label that has none, and a confident wrong answer is worse
    # than an honest refusal.
    "UNKNOWN",    # '???', 'NULL', 'unknown' — the value is missing, not a category
    "TEST",       # 'DELETE ME', 'test', 'asdf' — leaked test data
    "MISLANDED",  # 'cold', 'pipe burst' — a description sitting in the wrong column
)

# Stems the DETERMINISTIC rule may use. Each is the canonical concept's own name
# or a plain prefix of it, so matching is identity rather than inference. Terms
# that require knowing what a word MEANS — Exterminator, Sprinkler, Janitorial,
# Vertical Transport, Badge — are deliberately absent: those are the model's job,
# and putting them here would flatter the rule and hide the agent's contribution.
_IDENTITY_STEMS: tuple[tuple[str, str], ...] = (
    ("hvac", "HVAC"),
    ("plumb", "PLUMBING"),
    ("electric", "ELECTRICAL"),
    ("elec", "ELECTRICAL"),
    ("pest", "PEST"),
    ("fire", "FIRE_SAFETY"),
    ("elevator", "ELEVATOR"),
    ("clean", "CLEANING"),
    ("network", "IT_NETWORK"),
    ("security", "SECURITY"),
    ("access", "ACCESS_CONTROL"),
    ("general", "GENERAL"),
)

_PUNCT = re.compile(r"[^a-z0-9]+")


def normalise(label: str) -> str:
    """Lowercase and flatten punctuation, so `Fire/Safety` and `fire safety` match."""
    return _PUNCT.sub(" ", label.lower()).strip()


def deterministic_map(label: str) -> str | None:
    """Decide a label by identity alone, or return None and leave it to the model."""
    n = normalise(label)
    for stem, canonical in _IDENTITY_STEMS:
        if stem in n:
            return canonical
    return None


def split(labels: list[str]) -> tuple[dict[str, str], list[str]]:
    """Partition labels into what code decided and what needs the model."""
    decided = {lab: c for lab in labels if (c := deterministic_map(lab)) is not None}
    return decided, [lab for lab in labels if lab not in decided]


# --------------------------------------------------------------------------- #
# The model call
# --------------------------------------------------------------------------- #

_SYSTEM = (
    "You classify facility-maintenance ticket categories. "
    "You answer only with the JSON described, and only with categories from the "
    "list you are given. If a value is not a category at all, say so using the "
    "escape hatches rather than guessing a plausible one."
)

_SCHEMA = {
    "type": "object",
    "properties": {
        "mappings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "raw_value": {"type": "string"},
                    "canonical": {"type": "string", "enum": list(CANONICAL)},
                    "confidence": {"type": "number"},
                    "reason": {"type": "string"},
                },
                "required": ["raw_value", "canonical", "confidence", "reason"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["mappings"],
    "additionalProperties": False,
}


def build_prompt(labels: list[tuple[str, int]]) -> str:
    """labels: (raw_value, ticket_count) — the count signals which matter."""
    listing = "\n".join(f"  {v!r}  ({n} tickets)" for v, n in labels)
    return f"""These are values from the `category` column of a facility-maintenance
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
  TEST             the value is leaked test data
  MISLANDED        the value is a ticket DESCRIPTION that ended up in the
                   category column by mistake, not a category name

VALUES TO MAP ({len(labels)}):
{listing}

Return one entry per value, with a short reason. For anything where a
reasonable person could disagree, set confidence below 0.9 so a human reviews it.
"""


@dataclass
class ClassificationRun:
    decided_by_code: dict[str, str]
    decided_by_model: dict[str, str]
    reasons: dict[str, str] = field(default_factory=dict)
    confidence: dict[str, float] = field(default_factory=dict)
    model: str = ""
    prompt_tokens: int = 0
    completion_tokens: int = 0
    seconds: float = 0.0
    off_enum: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)

    @property
    def total(self) -> int:
        return len(self.decided_by_code) + len(self.decided_by_model)

    @property
    def agent_share(self) -> float:
        return len(self.decided_by_model) / self.total if self.total else 0.0


def classify(labels: list[tuple[str, int]], *, model: str | None = None) -> ClassificationRun:
    """Send the undecided labels to the model and validate what comes back."""
    run = ClassificationRun({}, {})
    if not labels:
        return run

    completion = llm.complete(
        build_prompt(labels), system=_SYSTEM, schema=_SCHEMA, model=model
    )
    run.model = completion.model
    run.prompt_tokens = completion.prompt_tokens
    run.completion_tokens = completion.completion_tokens
    run.seconds = completion.seconds

    payload = llm.extract_json(completion.text)
    entries = payload.get("mappings", payload) if isinstance(payload, dict) else payload

    asked = {v for v, _ in labels}
    for entry in entries:
        raw = entry.get("raw_value")
        canonical = entry.get("canonical")
        if raw not in asked:
            continue  # a label we did not ask about — ignore rather than trust
        if canonical not in CANONICAL:
            # The schema said enum; not every model honours it. Record and drop:
            # an out-of-enum value must never reach the seed file.
            run.off_enum.append(f"{raw} -> {canonical}")
            continue
        run.decided_by_model[raw] = canonical
        run.reasons[raw] = (entry.get("reason") or "")[:200]
        run.confidence[raw] = float(entry.get("confidence") or 0)

    run.missing = sorted(asked - set(run.decided_by_model))
    return run


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #


def load_labels_from_db() -> list[tuple[str, int]]:
    """The RAW distinct categories, with ticket counts, read from bronze.

    Reads bronze rather than silver, and the distinction is not cosmetic: silver
    has already applied whatever map currently exists, so reading it would show
    canonical values mixed with unmapped raw ones and the input would shrink on
    every run. Found by running the agent twice — 70 labels became 42.

    Bronze is the only layer whose category column is guaranteed to be what the
    source actually said, which is the thing this agent is supposed to classify.

    The swap repair is applied here because it is a deterministic fix that runs
    *before* classification in the pipeline too — 45 of the original 115 labels
    were descriptions in the wrong column, and asking a model about those wastes
    a decision on a value that should never have been a category.
    """
    from pipeline import db
    from pipeline.transform import needs_category_swap

    with db.connect() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT category, description, count(*) FROM bronze.tickets "
            "WHERE category IS NOT NULL AND category <> '' "
            "GROUP BY 1, 2"
        )
        tally: dict[str, int] = {}
        for category, description, n in cur.fetchall():
            # After repair the real category is whatever was in `description`.
            label = description if needs_category_swap(category, description) else category
            if label:
                tally[label] = tally.get(label, 0) + n

    return sorted(tally.items(), key=lambda kv: -kv[1])


def write_seed(run: ClassificationRun, labels: dict[str, int], path: Path | None = None) -> Path:
    """Write the reviewable map. `decided_by` is the column that keeps us honest."""
    path = path or SEED_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    for raw, canonical in sorted({**run.decided_by_code, **run.decided_by_model}.items()):
        by_model = raw in run.decided_by_model
        rows.append(
            {
                "raw_value": raw,
                "canonical": canonical,
                "decided_by": "model" if by_model else "code",
                "tickets": labels.get(raw, 0),
                "confidence": f"{run.confidence.get(raw, 1.0):.2f}",
                "reason": run.reasons.get(raw, "identity match on the canonical name"),
            }
        )
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(
            fh, fieldnames=["raw_value", "canonical", "decided_by", "tickets", "confidence", "reason"]
        )
        writer.writeheader()
        writer.writerows(rows)
    return path


def run(model: str | None = None) -> ClassificationRun:
    """Full pass: code first, model on the remainder, seed written, run recorded."""
    labels = load_labels_from_db()
    counts = dict(labels)
    decided, undecided = split([v for v, _ in labels])

    log.info(
        "%d labels: %d decided by code, %d need the model (%.0f%%)",
        len(labels), len(decided), len(undecided), 100 * len(undecided) / max(len(labels), 1),
    )

    result = classify([(v, counts[v]) for v in undecided], model=model)
    result.decided_by_code = decided

    write_seed(result, counts)
    RUN_LOG.parent.mkdir(parents=True, exist_ok=True)
    RUN_LOG.write_text(
        json.dumps(
            {
                "model": result.model,
                "labels_total": len(labels),
                "decided_by_code": len(result.decided_by_code),
                "decided_by_model": len(result.decided_by_model),
                "agent_share": round(result.agent_share, 3),
                "prompt_tokens": result.prompt_tokens,
                "completion_tokens": result.completion_tokens,
                "seconds": round(result.seconds, 2),
                "off_enum": result.off_enum,
                "missing": result.missing,
            },
            indent=2,
        )
    )
    return result
