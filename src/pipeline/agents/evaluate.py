"""Scoring the classification agent against the seed a human reviewed.

READ THIS BEFORE READING A NUMBER THIS FILE PRINTS.

THIS IS PRIMARILY A REGRESSION HARNESS AND ONLY SECONDARILY AN ACCURACY ONE.
The golden set is `seeds/category_map.csv`, frozen at `tests/fixtures/
category_golden.csv` — and that file IS this agent's own output, after a human
reviewed it and overrode one row. So scoring against it answers "does this prompt
still reproduce what we approved last time", not "is this prompt right". A prompt
that shares the model's blind spots scores 100% here. Every accuracy figure below
carries that caveat, and the harness prints it on every run rather than leaving it
in a docstring nobody opens.

What it is still worth measuring, and why each metric earns its line:

  accuracy vs golden      the headline, with the circularity above attached
  format compliance       share of entries parsed WITHOUT the `_KEY_ALIASES`
                          rescue in categories.py. That rescue exists because
                          free models accept `response_format` and then ignore
                          it; a prompt change that quietly costs schema
                          adherence would otherwise be invisible, because the
                          rescue hides it
  enum violations         a canonical outside the closed set came back
  coverage                answered / asked. This is the one that catches the
                          SILENT ZERO — a reply that is valid JSON, parses
                          cleanly, and yields zero usable rows. That failure
                          really happened (0 of 31, no error raised), and
                          accuracy alone reports it as 0% with no cause
  tokens and latency      the cost side of any prompt change
  confidence calibration  the prompt asks for confidence below 0.9 on debatable
                          values. Nothing has ever checked whether the
                          instruction works. Accuracy is reported separately for
                          the sub-0.9 and the 0.9-and-above answers, so "the
                          model flags its own doubtful calls" becomes a number
                          instead of a hope

Offline by default. There is no `OPENROUTER_API_KEY` in CI, so `make eval`
replays a cassette and never constructs a request; see cassette.py. The tape it
replays is RECONSTRUCTED from the committed seed rather than captured from the
wire — `tests/fixtures/cassettes/*_reconstructed.json` says so in its own header,
and `reconstruct_cassette` below is the code that builds it.

The ablation variants (prompts/classify_categories_ablation_*.md) each remove
exactly one element the v2 prompt claims is load-bearing. There is no v1 in git
history to A/B against — the file arrived at v2 — and ablation is the better
experiment anyway: it tests the specific claims the prompt makes about itself.
Running them needs a key, because a cassette can only replay a prompt someone
already paid for.
"""

from __future__ import annotations

import argparse
import copy
import csv
import json
import re
import statistics
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pipeline.agents import cassette as tapes
from pipeline.agents import categories as cat
from pipeline.agents import llm, prompts
from pipeline.config import ROOT

FIXTURES = ROOT / "tests" / "fixtures"
GOLDEN_FILE = FIXTURES / "category_golden.csv"
RECONSTRUCTED = FIXTURES / "cassettes" / "classify_categories_v2_reconstructed.json"
LIVE_CASSETTE = FIXTURES / "cassettes" / "classify_categories_live.json"
REPORT_DIR = ROOT / "agent_output"

BASELINE = "baseline"

# name -> prompts/<file>.md. The ablations are separate files rather than edits
# to the v2 prompt: the thing being tested must stay on disk unchanged while its
# variants are scored beside it.
VARIANTS: dict[str, str] = {
    BASELINE: "classify_categories",
    "no_escape_hatches": "classify_categories_ablation_no_escape_hatches",
    "no_confidence": "classify_categories_ablation_no_confidence",
}

# The escape hatches, named here because the ablation has to remove them from the
# JSON schema as well as from the prompt text. Leaving them in the enum would
# ablate half the mechanism and report the result as if it were the whole.
ESCAPE_HATCHES: tuple[str, ...] = ("UNKNOWN", "TEST", "MISLANDED")

# The prompt's own words: "set confidence below 0.9 so a human reviews it". The
# threshold is the prompt's, not ours — changing it here would score the model
# against an instruction it was never given.
CONFIDENCE_THRESHOLD = 0.9

# How the reconstruction recovers the model's original answer for a row a human
# overrode. The human left it in the reason column ("HUMAN OVERRIDE: model said
# UNKNOWN"), which is the audit trail doing real work: without it the one case
# where ground truth and model output genuinely differ would be unrecoverable,
# and a harness that scores 31/31 measures nothing.
_OVERRIDE_MARKER = re.compile(r"model said ([A-Z_]+)")

CIRCULARITY_WARNING = (
    "  REGRESSION HARNESS, NOT AN ACCURACY BENCHMARK.\n"
    "  The golden set is this agent's own output with one human override on top.\n"
    "  A score here means 'reproduces what we approved', not 'is correct'. A prompt\n"
    "  that shares the model's blind spots scores 100%.\n"
)


class EvalError(RuntimeError):
    """The harness cannot produce a number it would be willing to print."""


# --------------------------------------------------------------------------- #
# The golden set
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class GoldenRow:
    raw_value: str
    canonical: str
    decided_by: str  # code | model | human
    tickets: int
    confidence: float
    reason: str


def load_golden(path: Path = GOLDEN_FILE) -> list[GoldenRow]:
    """The frozen seed. 70 rows: 39 code, 30 model, 1 human override."""
    with path.open(newline="") as fh:
        rows = [
            GoldenRow(
                raw_value=r["raw_value"],
                canonical=r["canonical"],
                decided_by=r["decided_by"],
                tickets=int(r["tickets"]),
                confidence=float(r["confidence"]),
                reason=r["reason"],
            )
            for r in csv.DictReader(fh)
        ]
    if not rows:
        raise EvalError(f"{path} holds no rows")
    return rows


def labels_for_the_model(golden: Sequence[GoldenRow]) -> list[tuple[str, int]]:
    """The labels the deterministic rule could not decide, in a fixed order.

    Descending ticket count, then raw_value. The live run ordered by count alone
    and broke ties in whatever order the GROUP BY happened to return, which is
    not recoverable from the committed output — so the tie-break is ours. Any
    fixed order is fine as long as the cassette was recorded through this same
    function, because the cassette key is a hash of the rendered prompt.

    Rows a human overrode are included: the model was asked about them, and the
    override is precisely what we want scored.
    """
    rows = [r for r in golden if r.decided_by in ("model", "human")]
    return [(r.raw_value, r.tickets) for r in sorted(rows, key=lambda r: (-r.tickets, r.raw_value))]


def truth(golden: Sequence[GoldenRow]) -> dict[str, str]:
    return {r.raw_value: r.canonical for r in golden}


# --------------------------------------------------------------------------- #
# Building a request for an arbitrary prompt variant
# --------------------------------------------------------------------------- #


def render_prompt(prompt: prompts.Prompt, labels: Sequence[tuple[str, int]]) -> str:
    """Render any variant against the same label listing the agent sends.

    Deliberately not `cat.build_prompt`, which hardcodes the v2 file — an
    ablation needs a different prompt with an identical listing. The two are
    pinned to each other by a test, so the harness cannot drift into scoring a
    prompt the pipeline would never send.
    """
    listing = "\n".join(f"  {v!r}  ({n} tickets)" for v, n in labels)
    return prompt.render(count=len(labels), listing=listing)


def canonical_for(prompt: prompts.Prompt) -> tuple[str, ...]:
    """The closed set this variant offers, which is not always the full one."""
    if prompt.meta.get("ablates") == "escape_hatches":
        return tuple(c for c in cat.CANONICAL if c not in ESCAPE_HATCHES)
    return cat.CANONICAL


def schema_for(canonical: Sequence[str]) -> dict[str, Any]:
    """The agent's own schema with the enum narrowed to what a variant offers."""
    schema = copy.deepcopy(cat._SCHEMA)
    schema["properties"]["mappings"]["items"]["properties"]["canonical"]["enum"] = list(canonical)
    return schema


def model_for(prompt: prompts.Prompt, override: str | None = None) -> str:
    """The model to score against, pinned by the prompt's frontmatter.

    Not `llm.DEFAULT_MODEL`: that reads OPENROUTER_MODEL, so a stale shell
    variable would change the cassette key and turn a replay into a miss.
    """
    return override or prompt.meta.get("model") or llm.DEFAULT_MODEL


# --------------------------------------------------------------------------- #
# The scorer
# --------------------------------------------------------------------------- #


@dataclass
class ReplyScore:
    """One reply, scored. Every count is over one call, not one sweep."""

    asked: int
    entries: int = 0
    native_keys: int = 0
    rescued_keys: int = 0
    unreadable_keys: int = 0
    answered: int = 0
    correct: int = 0
    misses: list[tuple[str, str, str]] = field(default_factory=list)  # raw, said, golden
    off_enum: list[str] = field(default_factory=list)
    unasked: int = 0
    unanswered: list[str] = field(default_factory=list)
    low_confidence: tuple[int, int] = (0, 0)  # (answers below 0.9, of which correct)
    high_confidence: tuple[int, int] = (0, 0)
    prompt_tokens: int = 0
    completion_tokens: int = 0
    seconds: float = 0.0

    @property
    def accuracy(self) -> float:
        """Correct over ASKED, not over answered. A dropped label is a wrong one:
        scoring over answered would let a model that replies about three labels
        and skips the hard 28 report 100%."""
        return self.correct / self.asked if self.asked else 0.0

    @property
    def coverage(self) -> float:
        return self.answered / self.asked if self.asked else 0.0

    @property
    def format_compliance(self) -> float:
        """Share of entries that arrived with the field names we asked for.

        Three outcomes, not two: an entry is native, rescued by `_KEY_ALIASES`,
        or unreadable. The third is the interesting one — it is a reply that
        parses as JSON and yields nothing, and it is only visible here because
        the denominator is entries seen rather than entries kept.
        """
        return self.native_keys / self.entries if self.entries else 0.0

    def as_dict(self) -> dict[str, Any]:
        low_n, low_ok = self.low_confidence
        high_n, high_ok = self.high_confidence
        return {
            "asked": self.asked,
            "answered": self.answered,
            "correct": self.correct,
            "accuracy": round(self.accuracy, 4),
            "coverage": round(self.coverage, 4),
            "format_compliance": round(self.format_compliance, 4),
            "entries": self.entries,
            "native_keys": self.native_keys,
            "rescued_by_key_aliases": self.rescued_keys,
            "unreadable_keys": self.unreadable_keys,
            "enum_violations": len(self.off_enum),
            "off_enum": self.off_enum,
            "misses": [
                {"raw_value": raw, "said": said, "golden": gold}
                for raw, said, gold in self.misses
            ],
            "unanswered": self.unanswered,
            "unasked_entries": self.unasked,
            "confidence": {
                "below_0.9": {"n": low_n, "correct": low_ok},
                "at_or_above_0.9": {"n": high_n, "correct": high_ok},
            },
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "seconds": round(self.seconds, 2),
        }


def score_reply(
    completion: llm.Completion,
    labels: Sequence[tuple[str, int]],
    golden: dict[str, str],
    *,
    canonical: Sequence[str],
) -> ReplyScore:
    """Score one raw reply, reproducing the agent's own accept/drop decisions.

    It parses the reply here rather than calling `cat.classify`, because two of
    the six metrics are about the reply itself and `classify` has already thrown
    them away by the time it returns: the alias rescue is silent, and an entry
    dropped for an unknown key is indistinguishable from one never sent. The
    accept/drop rules below are the same ones, in the same order, and read
    `cat._KEY_ALIASES` directly so this measures the rescue that actually ships
    rather than a copy of it that can drift.
    """
    asked = {v for v, _ in labels}
    score = ReplyScore(
        asked=len(asked),
        prompt_tokens=completion.prompt_tokens,
        completion_tokens=completion.completion_tokens,
        seconds=completion.seconds,
    )

    payload = llm.extract_json(completion.text)
    entries = payload.get("mappings", payload) if isinstance(payload, dict) else payload
    if not isinstance(entries, list):
        raise EvalError(f"reply parsed as {type(entries).__name__}, not a list of mappings")

    answers: dict[str, tuple[str, float]] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        score.entries += 1
        normalised = cat._normalise_keys(entry)
        needed = {"raw_value", "canonical"}
        if needed <= entry.keys():
            score.native_keys += 1
        elif needed <= normalised.keys():
            score.rescued_keys += 1
        else:
            score.unreadable_keys += 1
        raw = normalised.get("raw_value")
        said = normalised.get("canonical")
        if raw not in asked:
            score.unasked += 1
            continue
        if said not in canonical:
            score.off_enum.append(f"{raw} -> {said}")
            continue
        # `said` is str by the time it lands here — the `not in canonical` guard
        # above sends anything else to off_enum — but membership is not a form
        # mypy narrows, so it still reads the .get() as Any | None.
        answers[raw] = (said, float(normalised.get("confidence") or 0))  # type: ignore[assignment]

    score.answered = len(answers)
    low = [raw for raw, (_, c) in answers.items() if c < CONFIDENCE_THRESHOLD]
    high = [raw for raw in answers if raw not in low]
    for raw, (said, _) in sorted(answers.items()):
        if said == golden.get(raw):
            score.correct += 1
        else:
            score.misses.append((raw, said, golden.get(raw, "(not in golden)")))
    score.low_confidence = (len(low), sum(answers[r][0] == golden.get(r) for r in low))
    score.high_confidence = (len(high), sum(answers[r][0] == golden.get(r) for r in high))
    score.unanswered = sorted(asked - set(answers))
    return score


# --------------------------------------------------------------------------- #
# One variant, N repeats
# --------------------------------------------------------------------------- #


@dataclass
class VariantResult:
    name: str
    prompt_version: int
    model: str
    repeats: list[ReplyScore] = field(default_factory=list)
    error: str | None = None

    def spread(self, of) -> tuple[float, float]:
        """(mean, population stdev) of a per-repeat metric."""
        values = [float(of(r)) for r in self.repeats]
        if not values:
            return (0.0, 0.0)
        return (statistics.mean(values), statistics.pstdev(values))

    def as_dict(self) -> dict[str, Any]:
        if self.error is not None:
            return {"variant": self.name, "error": self.error}
        acc, acc_sd = self.spread(lambda r: r.accuracy)
        cov, cov_sd = self.spread(lambda r: r.coverage)
        fmt, fmt_sd = self.spread(lambda r: r.format_compliance)
        return {
            "variant": self.name,
            "prompt_version": self.prompt_version,
            "model": self.model,
            "runs": len(self.repeats),
            "accuracy_mean": round(acc, 4),
            "accuracy_stdev": round(acc_sd, 4),
            "coverage_mean": round(cov, 4),
            "coverage_stdev": round(cov_sd, 4),
            "format_compliance_mean": round(fmt, 4),
            "format_compliance_stdev": round(fmt_sd, 4),
            "enum_violations_mean": round(self.spread(lambda r: len(r.off_enum))[0], 2),
            "prompt_tokens_mean": round(self.spread(lambda r: r.prompt_tokens)[0], 1),
            "completion_tokens_mean": round(self.spread(lambda r: r.completion_tokens)[0], 1),
            "seconds_mean": round(self.spread(lambda r: r.seconds)[0], 2),
            "repeats": [r.as_dict() for r in self.repeats],
        }


def evaluate_variant(
    name: str,
    golden: Sequence[GoldenRow],
    *,
    repeats: int = 1,
    cassette: tapes.Cassette | None = None,
    model: str | None = None,
) -> VariantResult:
    """Score one prompt file `repeats` times against the golden set."""
    if name not in VARIANTS:
        raise EvalError(f"unknown variant {name!r} — known: {', '.join(sorted(VARIANTS))}")
    prompt = prompts.load(VARIANTS[name])
    labels = labels_for_the_model(golden)
    canonical = canonical_for(prompt)
    result = VariantResult(name=name, prompt_version=prompt.version, model=model_for(prompt, model))

    for _ in range(repeats):
        completion = llm.complete(
            render_prompt(prompt, labels),
            system=prompt.system,
            schema=schema_for(canonical),
            model=result.model,
            cassette=cassette,
        )
        result.repeats.append(
            score_reply(completion, labels, truth(golden), canonical=canonical)
        )
    return result


# --------------------------------------------------------------------------- #
# Reconstructing the cassette
# --------------------------------------------------------------------------- #

_PROVENANCE = [
    "RECONSTRUCTED, NOT CAPTURED FROM THE WIRE. Read this before trusting it.",
    "",
    "The recorded run of 2026-08 committed its OUTPUT (seeds/category_map.csv) and a",
    "SUMMARY (agent_output/classification_run.json), but never the raw reply. This",
    "tape rebuilds the reply the summary implies: one entry per seed row whose",
    "decided_by is model or human, carrying that row's canonical, confidence and",
    "reason -- which is exactly the shape of the `mappings` array the agent parses.",
    "",
    "What is real, and what is not:",
    "  real  -- the 31 raw_values, and 30 of the 31 canonicals, confidences and",
    "           reasons, taken verbatim from the committed seed",
    "  real  -- prompt_tokens, completion_tokens and seconds, from the run summary;",
    "           they describe the whole run, not this exact byte sequence",
    "  NOT   -- the JSON formatting, key order and whitespace. The model's actual",
    "           serialisation is unrecoverable",
    "  NOT   -- the 'DELETE ME' entry's canonical, which is restored to the model's",
    "           original UNKNOWN from the human's audit note in the seed's reason",
    "           column, and its reason, which the human overwrote",
    "  NOT   -- the 'DELETE ME' entry's confidence. The seed row shows 1.00 after the",
    "           override and the model's own value is not recoverable, so 1.00 is",
    "           carried through. Every calibration figure involving the one wrong",
    "           answer inherits that assumption",
    "",
    "So this tape supports a REGRESSION check -- parsing, coverage, enum adherence,",
    "accuracy against the approved seed -- and it cannot support a claim about what",
    "the model said character by character. Rebuild it with:",
    "  uv run python -m pipeline.agents.evaluate --reconstruct",
]

# The human overwrote this row's reason, so the model's own wording is gone. Said
# plainly in the tape rather than invented, because an invented sentence in a file
# a reader may skim as a transcript is exactly the confusion the header prevents.
_LOST_REASON = "(the model's reason for this row was overwritten by the human review)"


def reconstruct_cassette(
    golden: Sequence[GoldenRow],
    *,
    path: Path = RECONSTRUCTED,
    variant: str = BASELINE,
    prompt_tokens: int = 921,
    completion_tokens: int = 770,
    seconds: float = 42.8,
) -> Path:
    """Build the replay tape from the committed seed. See _PROVENANCE.

    The token and latency defaults are the measured numbers in
    agent_output/classification_run.json, not estimates.
    """
    prompt = prompts.load(VARIANTS[variant])
    labels = labels_for_the_model(golden)
    by_value = {r.raw_value: r for r in golden}

    mappings = []
    for raw, _ in labels:
        row = by_value[raw]
        canonical, reason = row.canonical, row.reason
        if row.decided_by == "human":
            # The one row where ground truth and model output genuinely differ.
            # Recording the human's correction here instead would give the
            # harness nothing to catch and turn 30/31 into a meaningless 31/31.
            found = _OVERRIDE_MARKER.search(row.reason)
            if not found:
                raise EvalError(
                    f"{raw!r} is decided_by=human but its reason does not say what the "
                    f"model originally said, so the model's answer cannot be recovered. "
                    f"Expected a note of the form 'model said UNKNOWN'."
                )
            canonical, reason = found.group(1), _LOST_REASON
        mappings.append(
            {
                "raw_value": raw,
                "canonical": canonical,
                "confidence": round(row.confidence, 2),
                "reason": reason,
            }
        )

    rendered = render_prompt(prompt, labels)
    model = model_for(prompt)
    key = tapes.key_for(model=model, system=prompt.system, prompt=rendered)
    document = {
        "version": tapes.FORMAT_VERSION,
        "_PROVENANCE": _PROVENANCE,
        "interactions": {
            key: {
                "request": {"model": model, "system": prompt.system, "prompt": rendered},
                "response": {
                    "text": json.dumps({"mappings": mappings}, indent=2),
                    "model": model,
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "seconds": seconds,
                },
            }
        },
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=2) + "\n")
    return path


# --------------------------------------------------------------------------- #
# Reporting
# --------------------------------------------------------------------------- #


def _pct(value: float) -> str:
    return f"{100 * value:5.1f}%"


def print_report(results: Iterable[VariantResult], *, replayed: bool) -> None:
    print()
    print(CIRCULARITY_WARNING)
    if replayed:
        print("  Source: a REPLAYED cassette reconstructed from the committed seed, not a")
        print("  live call. Repeats of a replay are identical by construction, so every")
        print("  stdev below is 0 and means nothing. Live numbers need OPENROUTER_API_KEY.")
        print("  One value on the tape is an assumption, not a record: the model's own")
        print("  confidence for the row a human overrode did not survive the override, so")
        print("  the seed's figure is carried through and the calibration split rests on")
        print("  it. The tape's _PROVENANCE header lists every such field.\n")

    for result in results:
        print(f"  {result.name}  (prompt v{result.prompt_version}, {result.model})")
        if result.error is not None:
            print(f"    NOT SCORED: {result.error}\n")
            continue
        acc, acc_sd = result.spread(lambda r: r.accuracy)
        cov, cov_sd = result.spread(lambda r: r.coverage)
        fmt, fmt_sd = result.spread(lambda r: r.format_compliance)
        first = result.repeats[0]
        print(f"    runs             : {len(result.repeats)}")
        print(f"    accuracy         : {_pct(acc)}  +/- {_pct(acc_sd)}   "
              f"({first.correct} of {first.asked} on run 1)")
        print(f"    coverage         : {_pct(cov)}  +/- {_pct(cov_sd)}   "
              f"answered / asked — the silent-zero detector")
        print(f"    format compliance: {_pct(fmt)}  +/- {_pct(fmt_sd)}   "
              f"parsed without the _KEY_ALIASES rescue")
        if first.rescued_keys or first.unreadable_keys:
            print(f"                       run 1: {first.rescued_keys} entries rescued by "
                  f"_KEY_ALIASES, {first.unreadable_keys} unreadable")
        print(f"    enum violations  : {result.spread(lambda r: len(r.off_enum))[0]:.1f} per run")
        print(f"    cost             : {result.spread(lambda r: r.prompt_tokens)[0]:.0f} in / "
              f"{result.spread(lambda r: r.completion_tokens)[0]:.0f} out tokens, "
              f"{result.spread(lambda r: r.seconds)[0]:.1f}s")

        low_n, low_ok = first.low_confidence
        high_n, high_ok = first.high_confidence
        print("    confidence calibration (run 1) — does 'below 0.9 means review me' work?")
        print(f"      below 0.9      : {low_ok}/{low_n} correct"
              f"{'  ' + _pct(low_ok / low_n) if low_n else '  (none)'}")
        print(f"      0.9 and above  : {high_ok}/{high_n} correct"
              f"{'  ' + _pct(high_ok / high_n) if high_n else '  (none)'}")
        # Only worth saying when there were errors to flag: with a clean run the
        # instruction has not been tested, and claiming it failed would be as
        # unfounded as claiming it worked.
        if first.misses and low_n and high_n and (low_ok / low_n) >= (high_ok / high_n):
            print("      READ THIS: the low-confidence answers are not the wrong ones. The")
            print("      instruction marked debatable-but-correct values, and the errors")
            print("      arrived at full confidence — so confidence is not a review filter.")

        for raw, said, gold in first.misses:
            print(f"    MISS: {raw!r} -> {said}, golden says {gold}")
        if first.off_enum:
            print(f"    OFF-ENUM (dropped): {first.off_enum}")
        if first.unanswered:
            print(f"    NOT ANSWERED      : {first.unanswered}")
        print()


def write_report(results: Sequence[VariantResult], path: Path, *, replayed: bool) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "harness": "regression, not accuracy — see the module docstring",
                "caveat": (
                    "the golden set is the agent's own reviewed output, so accuracy "
                    "measures reproduction of an approved answer, not correctness"
                ),
                "source": "replayed cassette (reconstructed)" if replayed else "live model",
                "golden": str(GOLDEN_FILE.relative_to(ROOT)),
                "variants": [r.as_dict() for r in results],
            },
            indent=2,
        )
        + "\n"
    )
    return path


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Score a classification prompt against the human-reviewed seed."
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="call the model for real and record a cassette (needs OPENROUTER_API_KEY)",
    )
    parser.add_argument(
        "--variants",
        default=BASELINE,
        help=f"comma-separated, or 'all'. known: {', '.join(sorted(VARIANTS))}",
    )
    parser.add_argument("--repeats", type=int, default=1, help="calls per variant (default 1)")
    parser.add_argument("--cassette", type=Path, default=None, help="tape to replay or record to")
    parser.add_argument("--model", default=None, help="override the prompt's pinned model")
    parser.add_argument("--out", type=Path, default=None, help="where to write the JSON report")
    parser.add_argument(
        "--reconstruct",
        action="store_true",
        help="rebuild the replay cassette from the golden seed and exit",
    )
    args = parser.parse_args(argv)

    golden = load_golden()

    if args.reconstruct:
        path = reconstruct_cassette(golden)
        print(f"\n  rebuilt {path} from {GOLDEN_FILE.name}")
        print("  it is reconstructed from committed output, not captured traffic — the")
        print("  file says so in its own header, and so should anything quoting it.\n")
        return 0

    names = sorted(VARIANTS) if args.variants == "all" else [
        n.strip() for n in args.variants.split(",") if n.strip()
    ]

    # Explicit either way: never `None`, which would consult the ambient
    # LLM_CASSETTE variables and let a stale shell decide whether this run cost
    # money or replayed a tape.
    if args.live:
        tape = tapes.Cassette(tapes.RECORD, args.cassette or LIVE_CASSETTE)
    else:
        tape = tapes.Cassette(tapes.REPLAY, args.cassette or RECONSTRUCTED)

    unknown = [n for n in names if n not in VARIANTS]
    if unknown:
        print(
            f"\n  unknown variant(s) {unknown} — known: {', '.join(sorted(VARIANTS))}\n",
            file=sys.stderr,
        )
        return 2

    results: list[VariantResult] = []
    failed = False
    for name in names:
        prompt = prompts.load(VARIANTS[name])
        unrun = VariantResult(
            name=name, prompt_version=prompt.version, model=model_for(prompt, args.model)
        )
        try:
            results.append(
                evaluate_variant(
                    name, golden, repeats=args.repeats, cassette=tape, model=args.model
                )
            )
        except tapes.CassetteMiss:
            # Expected offline for the ablations: nobody has paid for those
            # replies yet. Diagnosed as "not recorded", never as a low score —
            # an unrun variant reported as 0% would be a lie about the prompt.
            failed = True
            unrun.error = (
                # tape.path is Path | None on the dataclass, but CassetteMiss is
                # raised only from Cassette.read, past its own `assert self.path
                # is not None` — reaching this handler is proof the path is set.
                f"no recorded reply on {tape.path.name}. Ablations have never been "  # type: ignore[union-attr]
                f"run: score them with OPENROUTER_API_KEY set and "
                f"`make eval-ablation`, which records the tape as it goes."
            )
            results.append(unrun)
        except llm.LLMUnavailable as exc:
            failed = True
            unrun.error = f"cannot reach a model: {exc}"
            results.append(unrun)

    print_report(results, replayed=not args.live)
    out = args.out or REPORT_DIR / ("eval_live.json" if args.live else "eval_offline.json")
    write_report(results, out, replayed=not args.live)
    print(f"  wrote {out}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
