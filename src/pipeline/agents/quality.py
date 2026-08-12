"""Agent (b), second half — the data quality agent.

`profile.py` computes the hard evidence: null and disguised-null rates,
cardinality, top values, length percentiles and a value-shape histogram, none of
it inferred. This module hands that ~7.5 KB document to a model and asks for
ranked, justified rule PROPOSALS. The division is the design: arithmetic that a
`GROUP BY` would reproduce is never asked of a model, and the model is asked for
the one thing arithmetic cannot supply — a reading of what a number MEANS, and
which of two similar-looking anomalies is a defect rather than a fact.

THE OUTPUT IS PROPOSALS. THEY ARE NEVER EXECUTED.

`agent_output/dq_rules.json` is a document a human reads. Nothing in this
repository consumes it, and nothing should. To adopt a rule, an engineer writes
it into `transform.py` by hand and git records the diff, so every cleaning rule
in the pipeline is attributable to a person and reviewable as code. That gate is
a deliberate design property and not a missing feature: a model that can rewrite
the cleaning layer unattended is one bad night's inference away from silently
changing what every number downstream means, and the failure would look exactly
like a normal successful run.

DELETION IS STRUCTURALLY INEXPRESSIBLE.

`Action` has three members and none of them is DROP. A proposal that deletes
rows cannot be constructed here — not "is rejected by a check somebody could
later remove", but has no representation. The schema sent to the model carries
the same closed enum, the prompt states the rule in prose, and the validator
rejects anything that arrives outside it. Three layers, because the first two
are requests and only the third is enforcement. The pipeline's promise is that
a bad field never kills a row, and this is that promise expressed in a type.

THE SILENT ZERO.

Agent (c)'s first real run returned zero mappings with zero errors: the reply
was valid JSON, but the model had used its own field names and a strict reader
dropped every entry as unrecognised. A validator that returns an empty list is
indistinguishable from a clean table. So `QualityRun.silent_zero` is computed
explicitly, every rejection is recorded with a reason, and the CLI exits
non-zero and prints in capitals when the model answered and nothing survived.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

from pipeline.agents import llm, prompts
from pipeline.agents import profile as profiling
from pipeline.config import ROOT, SOURCE_COLUMNS

log = logging.getLogger(__name__)

RULES_FILE = ROOT / "agent_output" / "dq_rules.json"
PROMPT_NAME = "propose_quality_rules"
MAX_RULES = 12


class Action(str, Enum):
    """What a rule is allowed to do. There is no DROP, and there will not be one.

    FLAG  record the problem on the row and change no value
    MAP   rewrite the value to a canonical one
    NULL  replace the value with NULL and flag it
    """

    FLAG = "FLAG"
    MAP = "MAP"
    NULL = "NULL"


class Severity(str, Enum):
    HIGH = "HIGH"  # a downstream number is currently wrong
    MEDIUM = "MEDIUM"  # a value is unusable, but nothing is silently wrong
    LOW = "LOW"  # cosmetic or defensive


# Spellings that mean one of the three severities. Severity is editorial, not
# safety-critical, so a synonym is coerced and recorded rather than costing a
# good rule its place; `action` gets no such generosity.
_SEVERITY_SYNONYMS = {
    "critical": Severity.HIGH,
    "severe": Severity.HIGH,
    "major": Severity.HIGH,
    "warning": Severity.MEDIUM,
    "moderate": Severity.MEDIUM,
    "minor": Severity.LOW,
    "info": Severity.LOW,
    "informational": Severity.LOW,
    "cosmetic": Severity.LOW,
}


@dataclass(frozen=True)
class RuleProposal:
    """One proposed rule. A record of a suggestion, not an instruction."""

    rule_id: str
    column: str
    severity: Severity
    natural_language: str
    why_it_matters: str
    action: Action

    def to_dict(self) -> dict[str, object]:
        return {
            "rule_id": self.rule_id,
            "column": self.column,
            "severity": self.severity.value,
            "natural_language": self.natural_language,
            "why_it_matters": self.why_it_matters,
            "action": self.action.value,
        }


@dataclass(frozen=True)
class Rejection:
    """A proposal that did not survive validation, and why. Always reported."""

    reason: str
    detail: str

    def to_dict(self) -> dict[str, str]:
        return {"reason": self.reason, "detail": self.detail}


# --------------------------------------------------------------------------- #
# The model call
# --------------------------------------------------------------------------- #

# See categories._SCHEMA: annotated so callers can walk the nested literal
# without mypy collapsing the values to object.
_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "rules": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "rule_id": {"type": "string"},
                    "column": {"type": "string", "enum": list(SOURCE_COLUMNS)},
                    "severity": {"type": "string", "enum": [s.value for s in Severity]},
                    "natural_language": {"type": "string"},
                    "why_it_matters": {"type": "string"},
                    # The closed set, stated to the model as well as enforced
                    # below. DROP and DELETE are absent, not forbidden.
                    "action": {"type": "string", "enum": [a.value for a in Action]},
                },
                "required": [
                    "rule_id",
                    "column",
                    "severity",
                    "natural_language",
                    "why_it_matters",
                    "action",
                ],
                "additionalProperties": False,
            },
        }
    },
    "required": ["rules"],
    "additionalProperties": False,
}

# "Supports structured outputs" in a provider's metadata means the parameter is
# ACCEPTED, not that the output conforms — the lesson agent (c) paid for with a
# run that returned 0 of 31 and raised nothing. These are the field names free
# models actually use when they ignore the schema. Three lines here turn a
# silent zero into a working answer; `silent_zero` below catches the case where
# they are not enough.
_KEY_ALIASES = {
    "id": "rule_id",
    "name": "rule_id",
    "rule_name": "rule_id",
    "field": "column",
    "column_name": "column",
    "col": "column",
    "attribute": "column",
    "rule": "natural_language",
    "description": "natural_language",
    "statement": "natural_language",
    "rule_description": "natural_language",
    "condition": "natural_language",
    "rationale": "why_it_matters",
    "reason": "why_it_matters",
    "justification": "why_it_matters",
    "why": "why_it_matters",
    "impact": "why_it_matters",
    "explanation": "why_it_matters",
    "remediation": "action",
    "recommended_action": "action",
    "treatment": "action",
    "fix": "action",
    "priority": "severity",
    "level": "severity",
    "severity_level": "severity",
}

# Top-level keys a model might wrap the array in.
_LIST_KEYS = (
    "rules",
    "proposals",
    "rule_proposals",
    "quality_rules",
    "data_quality_rules",
    "findings",
    "checks",
)

# Deletion described in prose rather than declared in `action`. The verb list is
# deliberately paired with a row-shaped object so that "remove the currency
# symbol" and "strip the trailing period" survive — only proposals to destroy
# records are rejected.
_DESTRUCTIVE_RE = re.compile(
    r"\b(drop|delete|remove|purge|discard|truncate|filter\s+out|exclude|quarantine)\b"
    r"[^.]{0,40}?\b(row|rows|record|records|ticket|tickets|entry|entries)\b",
    re.IGNORECASE,
)

# Proxy for "cites the profile statistic that motivated the rule". A digit is
# not proof of evidence, but its ABSENCE is decent proof of its absence: every
# statistic in the profile is a number, so a justification containing no number
# did not quote one.
#
# The prompt tells the model this rule will be enforced, so it is enforced —
# a guardrail described but not applied trains nobody and misleads the reader.
# Rejected rules are written to the artifact in full, with their text, so a
# reviewer can still rescue one that was right but lazily argued. Nothing is
# deleted; it is filed under "opinion" rather than "finding".
_STATISTIC_RE = re.compile(r"\d")

_SLUG_RE = re.compile(r"[^a-z0-9]+")


def build_prompt(profile: profiling.TableProfile, max_rules: int = MAX_RULES) -> str:
    """Render the user prompt from prompts/propose_quality_rules.md.

    The rendered profile — never rows — is the entire payload. Its size is a
    function of the column count and value vocabulary, not of the row count, so
    this prompt costs the same at 10,280 rows and at 10 million.
    """
    return prompts.load(PROMPT_NAME).render(
        table=profile.table,
        rows=profile.rows,
        max_rules=max_rules,
        profile=profile.render(),
    )


def _normalise_keys(entry: dict) -> dict:
    return {_KEY_ALIASES.get(str(k).lower(), str(k).lower()): v for k, v in entry.items()}


def _entries(payload: object) -> list[dict]:
    """Find the list of proposals in whatever shape the reply arrived in."""
    if isinstance(payload, list):
        return [e for e in payload if isinstance(e, dict)]
    if isinstance(payload, dict):
        for key in _LIST_KEYS:
            value = payload.get(key)
            if isinstance(value, list):
                return [e for e in value if isinstance(e, dict)]
        # Last resort: the single list-of-objects in the document, whatever it
        # is called. Finding it is what lets `silent_zero` say "the model
        # answered and we understood none of it" rather than "the model said
        # nothing", which are different bugs with different fixes.
        for value in payload.values():
            if isinstance(value, list) and value and all(isinstance(e, dict) for e in value):
                return value
    return []


def _slug(text: str) -> str:
    return _SLUG_RE.sub("_", text.strip().lower()).strip("_")


@dataclass
class QualityRun:
    """What one pass produced, including everything it threw away."""

    rules: list[RuleProposal] = field(default_factory=list)
    rejected: list[Rejection] = field(default_factory=list)
    entries_returned: int = 0
    profile_bytes: int = 0
    model: str = ""
    prompt_tokens: int = 0
    completion_tokens: int = 0
    seconds: float = 0.0
    prompt_version: int = 0

    @property
    def silent_zero(self) -> bool:
        """The model answered and NOTHING survived validation.

        The failure agent (c) hit. An empty rule list looks identical to a clean
        table, so this is computed rather than left to be noticed.
        """
        return self.entries_returned > 0 and not self.rules

    def rejected_for(self, reason: str) -> list[Rejection]:
        return [r for r in self.rejected if r.reason == reason]

    @property
    def problems(self) -> list[str]:
        """Everything a human must be told before reading the rules."""
        issues: list[str] = []
        if self.entries_returned == 0:
            issues.append("THE MODEL RETURNED NO PROPOSALS AT ALL — check the reply shape")
        if self.silent_zero:
            issues.append(
                f"SILENT ZERO: the model returned {self.entries_returned} entries and "
                f"NONE survived validation. This is not a clean table — it is a parse "
                f"failure. Check _KEY_ALIASES against the field names it actually used."
            )
        for reason in ("action_not_allowed", "destructive_text"):
            hits = self.rejected_for(reason)
            if hits:
                issues.append(
                    f"{len(hits)} proposal(s) tried to destroy rows ({reason}) — "
                    f"the guardrail held, but the prompt is not being followed"
                )
        return issues

    def to_dict(self) -> dict[str, object]:
        return {
            # Stated in the artifact itself, because the artifact outlives the
            # conversation in which somebody explained it.
            "status": "PROPOSALS — NOT EXECUTED. A human promotes accepted rules "
            "into src/pipeline/transform.py by hand.",
            "model": self.model,
            "prompt_version": self.prompt_version,
            "profile_bytes": self.profile_bytes,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "seconds": round(self.seconds, 2),
            "entries_returned": self.entries_returned,
            "accepted": len(self.rules),
            "silent_zero": self.silent_zero,
            "problems": self.problems,
            "rejected": [r.to_dict() for r in self.rejected],
            "rules": [r.to_dict() for r in self.rules],
        }


def validate(entries: list[dict], *, columns: tuple[str, ...] = SOURCE_COLUMNS) -> tuple[
    list[RuleProposal], list[Rejection]
]:
    """Turn raw reply entries into proposals, recording every one that fails.

    Order matters only in that the first failing check names the rejection, and
    the checks are ordered so the most diagnostic reason wins: a proposal to
    delete rows is reported as a deletion attempt rather than as a missing
    justification it also happens to have.
    """
    kept: list[RuleProposal] = []
    rejected: list[Rejection] = []
    seen_ids: set[str] = set()

    for raw in entries:
        entry = _normalise_keys(raw)
        column = str(entry.get("column") or "").strip()
        label = column or "?"

        if column not in columns:
            rejected.append(Rejection("unknown_column", f"{label}: not a column of the profile"))
            continue

        # THE GUARDRAIL. `Action(value)` raises for anything outside the three
        # members, so DROP and DELETE die here even if the schema was ignored,
        # the prompt was misread, and the enum was echoed back verbatim.
        action_text = str(entry.get("action") or "").strip().upper()
        try:
            action = Action(action_text)
        except ValueError:
            rejected.append(
                Rejection("action_not_allowed", f"{label}: action {action_text or '(missing)'!r}")
            )
            continue

        statement = str(entry.get("natural_language") or "").strip()
        evidence = str(entry.get("why_it_matters") or "").strip()

        destructive = _DESTRUCTIVE_RE.search(f"{statement} {evidence}")
        if destructive:
            rejected.append(
                Rejection("destructive_text", f"{label}: proposes to {destructive.group(0)!r}")
            )
            continue

        if not statement:
            rejected.append(Rejection("missing_rule_text", f"{label}: no natural_language"))
            continue
        if not evidence:
            # Mandatory. A rule without evidence is an opinion, and the reviewer
            # already has opinions.
            rejected.append(Rejection("missing_evidence", f"{label}: no why_it_matters"))
            continue
        if not _STATISTIC_RE.search(evidence):
            rejected.append(
                Rejection("no_statistic_cited", f"{label}: {statement} — {evidence}")
            )
            continue

        severity_text = str(entry.get("severity") or "").strip().upper()
        try:
            severity = Severity(severity_text)
        except ValueError:
            severity = _SEVERITY_SYNONYMS.get(severity_text.lower(), Severity.MEDIUM)
            log.info("coerced severity %r to %s on %s", severity_text, severity.value, label)

        rule_id = _slug(str(entry.get("rule_id") or "")) or f"{column}_{action.value.lower()}"
        while rule_id in seen_ids:
            rule_id += "_2"
        seen_ids.add(rule_id)

        kept.append(
            RuleProposal(
                rule_id=rule_id,
                column=column,
                severity=severity,
                natural_language=statement,
                why_it_matters=evidence,
                action=action,
            )
        )

    return kept, rejected


def assess(
    profile: profiling.TableProfile,
    *,
    model: str | None = None,
    max_rules: int = MAX_RULES,
) -> QualityRun:
    """One call. Profile in, validated proposals out, nothing hidden."""
    run = QualityRun(profile_bytes=profile.size_bytes)
    if not profile.columns:
        return run

    prompt = prompts.load(PROMPT_NAME)
    completion = llm.complete(
        build_prompt(profile, max_rules), system=prompt.system, schema=_SCHEMA, model=model
    )
    run.prompt_version = prompt.version
    run.model = completion.model
    run.prompt_tokens = completion.prompt_tokens
    run.completion_tokens = completion.completion_tokens
    run.seconds = completion.seconds

    entries = _entries(llm.extract_json(completion.text))
    run.entries_returned = len(entries)
    run.rules, run.rejected = validate(entries)

    for problem in run.problems:
        log.error("%s", problem)
    for rejection in run.rejected:
        log.warning("rejected (%s) %s", rejection.reason, rejection.detail)
    return run


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #


def write_rules(run: QualityRun, path: Path | None = None) -> Path:
    path = path or RULES_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(run.to_dict(), indent=2) + "\n")
    return path


def run(*, model: str | None = None, max_rules: int = MAX_RULES) -> QualityRun:
    """Profile bronze, ask for rules, write the proposals. No rule is applied."""
    table_profile = profiling.profile_bronze()
    result = assess(table_profile, model=model, max_rules=max_rules)
    write_rules(result)
    return result


def _main(argv: list[str] | None = None) -> int:
    """`python -m pipeline.agents.quality`.

    Kept here rather than folded into `pipeline.agents.run` so the two agents
    stay independently runnable while three people are editing the repo.

    `make quality` and `make quality-dry` reach it. Those targets described
    themselves in this docstring for some time before either existed, which made
    the second agent findable only by someone already reading this file — a
    docstring that specifies a target is not a target, and `make help` is where
    people look for what a repo can do. `quality-dry` needs no key and no
    network: it prints the profile that would have been sent to the model, which
    is also the honest way to see what the agent is given before deciding whether
    its answer was worth the call.
    """
    import argparse
    import sys

    parser = argparse.ArgumentParser(description="Profile bronze and propose quality rules.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the deterministic profile and stop; no key, no network",
    )
    parser.add_argument("--model", default=None, help=f"override (default {llm.DEFAULT_MODEL})")
    parser.add_argument("--max-rules", type=int, default=MAX_RULES)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="  %(levelname)-7s %(message)s")

    table_profile = profiling.profile_bronze()
    print(f"\n  profile: {table_profile.rows} rows -> {table_profile.size_bytes} bytes")
    print("  (that size is a function of the columns, not the rows — see profile.py)\n")

    if args.dry_run:
        print(table_profile.render())
        return 0

    try:
        result = assess(table_profile, model=args.model, max_rules=args.max_rules)
    except llm.LLMUnavailable as exc:
        print(f"\n  cannot reach a model: {exc}\n", file=sys.stderr)
        print("  `--dry-run` prints the profile without a key.\n", file=sys.stderr)
        return 1

    path = write_rules(result)
    print(f"  model            : {result.model}")
    print(f"    returned       : {result.entries_returned}")
    print(f"    accepted       : {len(result.rules)}")
    print(f"    rejected       : {len(result.rejected)}")
    print(f"    tokens         : {result.prompt_tokens} in / {result.completion_tokens} out")
    print(f"    latency        : {result.seconds:.1f}s")
    for rejection in result.rejected:
        print(f"    REJECTED [{rejection.reason}] {rejection.detail}")
    for problem in result.problems:
        print(f"    !! {problem}")
    print(f"\n  wrote {path} — PROPOSALS ONLY. Nothing here is executed.")
    print("  Promote accepted rules into transform.py by hand.\n")
    return 1 if result.silent_zero else 0


if __name__ == "__main__":
    raise SystemExit(_main())
