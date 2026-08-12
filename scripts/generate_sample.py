"""Generate a larger sample delivery with the same defects as the real file.

    uv run python -m scripts.generate_sample --rows 50000

WHY RESAMPLE WHOLE ROWS RATHER THAN SYNTHESISE COLUMNS. The obvious generator
draws each column from its own distribution — 22 priority spellings here, 13
building names there. It produces a file with the right marginals and none of
the structure, and the structure is what this pipeline is built to survive:
`category` and `description` are swapped on the SAME 46 rows, a 999 in
`sla_hours` co-occurs with a particular kind of ticket, `status` disagrees with
`resolution_notes` on 43.8% of rows. Independent draws destroy every one of
those correlations, and a pipeline tested against them would be tested against
a problem nobody has.

So this samples ENTIRE ROWS from data/raw_tickets.csv with replacement. Every
co-occurrence in the source survives by construction, and the defect taxonomy —
seven timestamp formats plus bare epochs, inverted date pairs, disguised nulls,
sentinel costs and SLAs, test rows, junk buildings, broken ticket ids — arrives
at the same rate without any of it being restated here. When the real file
changes, this generator changes with it and no vocabulary in this module goes
stale. That is the whole argument for the design.

WHAT IS NOT RESAMPLED, because sampling would break it:

  ticket_id      Duplicated ids would be a defect the source does not have, and
                 would make the duplicate-claim analysis meaningless. Numbers
                 are minted fresh, ascending with random gaps, ordered by
                 created_at so the id-versus-time correlation the analysis
                 measures (Spearman rho) survives. The broken-id spellings
                 ('N/A', 'NULL', '') are re-applied at the source's own rate.

  resolution_notes  Only the "Duplicate of ticket #N" claims, and only the N.
                 analysis/duplicates.py reproduced the source's generator as
                 `target = child - Uniform{1..50}`; a resampled claim would
                 point at a number from the old file and the reproduction would
                 fail on the new one for a reason that says nothing about the
                 pipeline. The rule is re-applied against the new number.

The output is a DIFFERENT source_file, which is the point: bronze is keyed on
(source_file, source_row), so this lands alongside the original rather than
replacing it, and exercises the second-delivery paths — column_tags gaining a
row per column per file, the silver flag-drift alarm having something to
compare against, and the grain gate over a population it has not seen.
"""

from __future__ import annotations

import argparse
import csv
import random
import re
import sys
from pathlib import Path

from pipeline.config import DATA_FILE, SOURCE_COLUMNS
from pipeline.transform import parse_timestamp

# The claim the duplicates analysis reproduced: a duplicate points BACKWARDS at
# a ticket 1..50 numbers below it. Re-applied rather than resampled, so
# `uv run python -m analysis.duplicates` reaches the same finding on this file.
DUPLICATE_GAP = (1, 50)
_DUPLICATE_CLAIM_RE = re.compile(r"(duplicate of ticket #)(\d+)", re.IGNORECASE)

# Ticket numbers ascend with a random gap so they are neither dense nor
# shuffled — the source's are gapped too, which is what makes `child - 1..50`
# land on a real ticket most but not all of the time.
TICKET_GAP = (1, 6)
FIRST_TICKET = 1000

# Rows whose created_at will not parse have no place in a time ordering. They
# are scattered uniformly rather than piled at one end, because piling them
# would put every unparseable date in one contiguous block of ticket numbers
# and invent a correlation the source does not have.
_UNPARSEABLE_SORT_KEY = None


def load_source(path: Path) -> list[dict[str, str]]:
    """Read the real delivery. Raises rather than guessing if a column moved."""
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        header = tuple(reader.fieldnames or ())
        if header != SOURCE_COLUMNS:
            raise SystemExit(
                f"{path} has header {header}, expected {SOURCE_COLUMNS}. The row hash "
                f"is computed over SOURCE_COLUMNS in file order, so a reordered header "
                f"is a different file and this generator will not paper over it."
            )
        return list(reader)


def broken_id_spellings(rows: list[dict[str, str]]) -> list[str]:
    """The source's broken ticket ids, verbatim and at their own frequency.

    Returned as a flat list rather than a rate so the proportions carry without
    this module naming a single number: 9 'N/A', 8 blank and 5 'NULL' in the
    real file become the same 22-in-10,280 chance here.
    """
    return [r["ticket_id"] for r in rows if not r["ticket_id"].startswith("TKT-")]


def _sort_key(row: dict[str, str], rng: random.Random) -> tuple[int, float]:
    """Order by created_at, scattering the rows that have no usable one."""
    parsed = parse_timestamp(row["created_at"])
    if parsed is None:
        return (1, rng.random())
    return (0, parsed.timestamp())


def generate(
    source: list[dict[str, str]],
    rows: int,
    seed: int,
    drift: bool,
) -> list[dict[str, str]]:
    """Sample `rows` whole rows, then re-mint the two fields sampling breaks."""
    rng = random.Random(seed)
    broken = broken_id_spellings(source)
    broken_rate = len(broken) / len(source)

    sampled = [dict(rng.choice(source)) for _ in range(rows)]
    sampled.sort(key=lambda r: _sort_key(r, rng))

    number = FIRST_TICKET
    for row in sampled:
        number += rng.randint(*TICKET_GAP)

        note = row["resolution_notes"]
        if note and _DUPLICATE_CLAIM_RE.search(note):
            target = number - rng.randint(*DUPLICATE_GAP)
            row["resolution_notes"] = _DUPLICATE_CLAIM_RE.sub(
                lambda m, t=target: f"{m.group(1)}{t}", note  # type: ignore[misc]
            )

        # The id is assigned LAST so the duplicate claim above always points at
        # this row's own number minus a gap, whether or not the id is then
        # broken. A broken id does not stop the note claiming a duplicate — that
        # combination exists in the source and is exactly the kind of row a
        # naive join drops.
        row["ticket_id"] = rng.choice(broken) if rng.random() < broken_rate else f"TKT-{number}"

    if drift:
        _apply_drift(sampled, rng)
    return sampled


def _apply_drift(rows: list[dict[str, str]], rng: random.Random) -> None:
    """Blank a further tenth of the costs, to give the drift alarm something real.

    Deliberately ONE flag and deliberately large. silver's FLAG_DRIFT_THRESHOLD
    is a 20% relative move in a flag's share, so a change small enough to be
    ambiguous would demonstrate nothing; the point of `--drift` is to show the
    alarm firing and naming the flag, not to probe where its boundary sits. The
    boundary is what tests/test_silver.py is for.
    """
    for row in rows:
        if row["cost"] and rng.random() < 0.10:
            row["cost"] = ""


def write(rows: list[dict[str, str]], out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(SOURCE_COLUMNS))
        writer.writeheader()
        writer.writerows(rows)


def summarise(rows: list[dict[str, str]], source: list[dict[str, str]]) -> str:
    """Report the sample beside the source, as rates — the only fair comparison.

    Counts would say nothing: of course 50,000 rows carry more sentinels than
    10,280. What matters is that the RATE survived resampling, because that is
    the claim this generator makes about itself.
    """
    def rate(rs: list[dict[str, str]], pred) -> float:
        return sum(1 for r in rs if pred(r)) / len(rs)

    checks = {
        "blank cost": lambda r: r["cost"] == "",
        "sentinel sla (999/0/-1)": lambda r: r["sla_hours"] in ("999", "0", "-1"),
        "blank priority": lambda r: r["priority"] == "",
        "duplicate claim": lambda r: "duplicate of ticket" in (r["resolution_notes"] or "").lower(),
        "broken ticket_id": lambda r: not r["ticket_id"].startswith("TKT-"),
        "test row marker": lambda r: r["category"] == "DELETE ME"
        or r["description"] in ("ignore this row", "."),
    }
    lines = [f"  {'':<26}{'source':>10}{'sample':>10}{'delta':>9}"]
    for name, pred in checks.items():
        a, b = rate(source, pred), rate(rows, pred)
        lines.append(f"  {name:<26}{a:>9.2%}{b:>10.2%}{b - a:>+9.2%}")
    ids = [r["ticket_id"] for r in rows if r["ticket_id"].startswith("TKT-")]
    lines.append(f"  {'distinct TKT- ids':<26}{'':>9}{len(set(ids)):>10,}{'':>9}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m scripts.generate_sample",
        description="Resample the real delivery into a larger one with the same defects.",
    )
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument(
        "--seed",
        type=int,
        default=20260812,
        help="fixed by default, so the same file is reproducible byte for byte",
    )
    parser.add_argument("--out", type=Path, default=Path("data/sample_50k.csv"))
    parser.add_argument(
        "--drift",
        action="store_true",
        help="blank a further tenth of the costs, so the silver drift alarm fires",
    )
    args = parser.parse_args(argv)

    if args.rows < 1:
        raise SystemExit("--rows must be at least 1")

    source = load_source(DATA_FILE)
    rows = generate(source, args.rows, args.seed, args.drift)
    write(rows, args.out)

    print(f"\n  wrote {len(rows):,} rows to {args.out}  (seed {args.seed}"
          f"{', drifted' if args.drift else ''})")
    print(f"  {args.out.stat().st_size / 1e6:.1f} MB\n")
    print("  DEFECT RATES — the claim this generator makes about itself:")
    print(summarise(rows, source))
    print(
        "\n  Land it beside the original (bronze is keyed on source_file, so it adds\n"
        "  rather than replaces):\n\n"
        f"    TURGON_DATA_FILE={args.out} uv run python -m pipeline.run\n"
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
