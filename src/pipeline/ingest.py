"""One command for an operator: load, then say what a human owes the pipeline.

    make ingest        # load, detect, and act where acting is safe
    make ingest-dry    # load and detect only; call no model even if a key is set

WHY THIS IS A SEPARATE MODULE AND NOT A FLAG ON `make run`.

`pipeline.run` is the thing CI runs twice to prove idempotency, the thing that must
work on a laptop with no credentials, and the thing tests/test_run.py proves cannot
reach `pipeline.agents`. Putting "and sometimes call a model" inside it would delete
all three properties to save a second command.

So the layering is: `run` is the machine, `ingest` is the operator standing next to
it. This module MAY import the agents; `run` may not, and the import-graph test
lists the nine modules that are held to that and this is deliberately not one of
them. Everything below either runs the deterministic pipeline, reads what it
recorded, or calls an agent that only ever writes a proposal.

WHAT IT WILL NOT DO: apply a new mapping and carry on.

When the agent classifies a label the seed has never seen, this stops and tells you
to read `git diff seeds/`. It does not re-run silver to pick the mapping up. That is
not timidity -- it is the measurement. The eval harness scored the model's own
confidence and found the single wrong answer arrived at confidence 1.00, so
"apply anything the model was sure about" is precisely the rule that would have
shipped the error. A human reads the diff; that is the gate, and a gate you can
skip by adding a flag is a suggestion.

Exit codes, because this is meant to be run by a scheduler eventually:
    0  nothing owed, or a diagnosis was produced and printed
    1  the load itself failed -- the pipeline's own exit code, unchanged
    2  a human owes the pipeline something (new labels were classified, or a
       drift was found and no key was available to investigate it)
"""

from __future__ import annotations

import argparse
import contextlib
import logging
from dataclasses import dataclass, field

from psycopg2.extensions import connection as Connection

from pipeline import db, run
from pipeline.agents import categories as cat
from pipeline.agents import llm
from pipeline.agents import triage as tg

log = logging.getLogger("pipeline.ingest")


@dataclass
class Owed:
    """What the load found that a deterministic rule cannot settle."""

    new_labels: list[tuple[str, int]] = field(default_factory=list)
    drifts: list[tg.Drift] = field(default_factory=list)

    @property
    def anything(self) -> bool:
        return bool(self.new_labels or self.drifts)


def detect(conn: Connection) -> Owed:
    """Read what the load recorded. No model, no network, always safe to call.

    Both halves are free and neither needs a key, which is the reason this can run
    on every ingest: the expensive step is only ever reached when one of these is
    non-empty.
    """
    labels = cat.load_labels_from_db()
    return Owed(new_labels=cat.new_labels(labels), drifts=tg.find_drift(conn))


def _render(owed: Owed) -> str:
    if not owed.anything:
        return "  Nothing owed: no new labels, no flag moved past the threshold."
    lines = []
    if owed.new_labels:
        names = ", ".join(repr(v) for v, _ in owed.new_labels[:6])
        more = f" (+{len(owed.new_labels) - 6} more)" if len(owed.new_labels) > 6 else ""
        lines.append(f"  {len(owed.new_labels)} label(s) the seed has never decided: {names}{more}")
    for d in owed.drifts:
        lines.append(f"  drift — {d.render()}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:  # pragma: no cover - entry point
    parser = argparse.ArgumentParser(
        prog="python -m pipeline.ingest",
        description="Load the pipeline, then report or investigate what it found.",
    )
    parser.add_argument("--dry-run", action="store_true",
                        help="detect only; call no model even if a key is set")
    parser.add_argument("--model", default=None)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)-7s %(name)s: %(message)s")

    with contextlib.closing(db.connect()) as conn:
        # 1. THE MACHINE. Unchanged, deterministic, and its exit code is ours if it
        #    fails: an ingest that could not load has nothing to report about.
        report = run.run_pipeline(conn, run.DEFAULT_STAGES)
        print(report.render())
        if not report.ok:
            return 1

        # 2. DETECTION. Free, offline, and the only part that runs unconditionally.
        owed = detect(conn)
        print("\n" + "=" * 78)
        print("  WHAT THE LOAD FOUND")
        print("=" * 78)
        print(_render(owed))

        if not owed.anything:
            print()
            return 0
        if args.dry_run:
            print("\n  --dry-run: stopping before any model call.\n")
            return 2

        needs_human = False

        # 3. NEW VOCABULARY. The agent proposes; this stops so a human can read it.
        if owed.new_labels:
            print(f"\n  Classifying {len(owed.new_labels)} new label(s) ...")
            try:
                result = cat.run(model=args.model, incremental=True)
            except llm.LLMUnavailable as exc:
                print(f"\n  NOT CLASSIFIED — {exc}")
                print("  The rows are safe: they carry the raw value and are flagged")
                print("  category_unmapped. Run `make agents` when a key is available.\n")
                return 2
            print(f"  {len(result.decided_by_model)} decided by the model, "
                  f"{len(result.decided_by_code)} by the rule.")
            print("\n  seeds/category_map.csv HAS CHANGED AND IS NOT YET APPLIED.")
            print("  Read it before it reaches silver:")
            print("      git diff seeds/category_map.csv")
            print("  then `make run` again to apply what you accept. Nothing was applied")
            print("  here on purpose — the eval measured the model's single wrong answer")
            print("  arriving at full confidence, so 'apply what it was sure about' is")
            print("  exactly the rule that would have shipped it.")
            needs_human = True

        # 4. DRIFT. Diagnosis only — it writes a verdict and never the data, so it
        #    is safe to run unattended and its output is just a report.
        if owed.drifts:
            print(f"\n  Investigating {len(owed.drifts)} drift(s) ...")
            tg.apply_schema(conn)
            verdicts = []
            for d in owed.drifts:
                try:
                    v = tg.investigate(conn, d, model=args.model)
                except (tg.TriageError, llm.LLMUnavailable) as exc:
                    print(f"  {d.flag}: not investigated — {exc}")
                    needs_human = True
                    continue
                tg.record(conn, v)
                verdicts.append(v)
            if verdicts:
                print(tg.render(verdicts))

        return 2 if needs_human else 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
