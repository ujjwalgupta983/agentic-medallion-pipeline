"""Entry point for the agents. `make agents`, or `make agents-dry` without a key.

Deliberately separate from `pipeline.run`: the pipeline makes zero network calls
and needs no key, because the agents' output is a committed CSV. This is the only
thing in the project that talks to a model, and it is run by a human on purpose.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pipeline.agents import categories as cat
from pipeline.agents.llm import DEFAULT_MODEL, LLMUnavailable

log = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the classification agent.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="write only what the deterministic rule decides; make no network call",
    )
    parser.add_argument("--model", default=None, help=f"override (default {DEFAULT_MODEL})")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="  %(levelname)-7s %(message)s")

    labels = cat.load_labels_from_db()
    counts = dict(labels)
    decided, undecided = cat.split([v for v, _ in labels])

    print(f"\n  {len(labels)} distinct categories")
    print(f"    decided by code : {len(decided):>3}  ({sum(counts[v] for v in decided):,} tickets)")
    print(
        f"    needs the model : {len(undecided):>3}  "
        f"({sum(counts[v] for v in undecided):,} tickets)"
    )

    if args.dry_run:
        run = cat.ClassificationRun(decided_by_code=decided, decided_by_model={})
        path = cat.write_seed(run, counts)
        print(f"\n  dry run — wrote {len(decided)} rows to {path}")
        print("  the remaining labels stay unmapped until the agent runs.\n")
        return 0

    try:
        run = cat.run(model=args.model)
    except LLMUnavailable as exc:
        print(f"\n  cannot reach a model: {exc}\n", file=sys.stderr)
        print("  `make agents-dry` writes the deterministic half without a key.\n", file=sys.stderr)
        return 1

    print(f"\n  model            : {run.model}")
    print(f"    decided        : {len(run.decided_by_model)} of {len(undecided)}")
    print(f"    tokens         : {run.prompt_tokens} in / {run.completion_tokens} out")
    print(f"    latency        : {run.seconds:.1f}s")
    print(f"    agent's share  : {run.agent_share:.0%} of all labels")
    if run.off_enum:
        print(f"    OFF-ENUM (dropped): {run.off_enum}")
    if run.missing:
        print(f"    NOT ANSWERED      : {run.missing}")
    print(f"\n  wrote {cat.SEED_FILE}  — review it before committing.\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
