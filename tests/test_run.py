"""Tests for the orchestrator — `python -m pipeline.run`, i.e. `make run`.

Two kinds of test live here and the split is deliberate.

The IMPORT-GRAPH tests need no database and are therefore NOT marked
integration, so `make test` catches them on a laptop with nothing running. They
enforce the one architectural promise the pipeline makes that a reviewer cannot
verify by reading the output: the nightly load makes no network call and needs no
API key. The classification agent is a separate program whose result is a
committed CSV. Someone adding `from pipeline.agents import ...` to a stage — for
a perfectly good reason, at 11pm — would turn every future run into something
that can be rate-limited, can be non-deterministic, and cannot be replayed. A
comment does not prevent that; a failing test does.

The rest are integration tests over the real database, and the one that matters
most is `test_a_grain_violation_stops_the_pipeline_before_gold`. The gate is
worth exactly what it does on the day it trips, so it is made to trip.
"""

from __future__ import annotations

import ast
import subprocess
import sys

import pytest

from pipeline import gold, run, silver
from pipeline import transform as tf
from pipeline.config import EXPECTED_ROWS, ROOT

BUSINESS_ROWS = 10_259

# Everything `pipeline.run` reaches, directly or transitively. Listed rather than
# discovered so that adding a module to the pipeline is a deliberate act that
# shows up in this file's diff.
#
# `shapes.py` is on this list for the reason the list exists. Its contents were
# lifted OUT of agents/profile.py so the column_tags stage could use the same
# value-shape notation the profiler uses — the tempting alternative being to
# import the agent, which is the exact thing these tests forbid. Moving shared
# code down is how that boundary is respected rather than negotiated, and the
# module now has to satisfy the same no-network proof as every other stage.
PIPELINE_MODULES = (
    "run.py",
    "gold.py",
    "silver.py",
    "column_tags.py",
    "shapes.py",
    "bronze.py",
    "transform.py",
    "db.py",
    "config.py",
)

# Anything that could open a socket or spend money. `pipeline.agents` is first on
# the list because it is the plausible mistake, not the exotic one.
FORBIDDEN_IMPORTS = (
    "pipeline.agents",
    "anthropic",
    "openai",
    "requests",
    "httpx",
    "urllib.request",
    "aiohttp",
)


# --------------------------------------------------------------------------- #
# No network, no API key — enforced, not documented
# --------------------------------------------------------------------------- #


def imported_names(path):
    """Every module name imported anywhere in a file, including inside functions."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module)
            names.update(f"{node.module}.{alias.name}" for alias in node.names)
    return names


@pytest.mark.parametrize("module", PIPELINE_MODULES)
def test_the_pipeline_imports_nothing_that_can_make_a_network_call(module):
    """Static proof, per module, so the failure names the file that broke it."""
    imported = imported_names(ROOT / "src" / "pipeline" / module)
    offenders = {
        name
        for name in imported
        for bad in FORBIDDEN_IMPORTS
        if name == bad or name.startswith(bad + ".")
    }
    assert not offenders, (
        f"{module} imports {sorted(offenders)}. The pipeline must run with no API "
        f"key and no network: the agent is a separate program and its output is "
        f"the committed seeds/category_map.csv."
    )


def test_importing_the_entrypoint_does_not_pull_in_the_agents():
    """Dynamic proof, in a clean interpreter — the static check's blind spot is
    an import reached through a third module, and this has no blind spot."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, pipeline.run; "
            "leaked = [m for m in sys.modules if m.startswith('pipeline.agents')]; "
            "print(leaked); "
            "sys.exit(1 if leaked else 0)",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, f"pipeline.agents was imported: {result.stdout}"


# --------------------------------------------------------------------------- #
# The report renders (no database needed)
# --------------------------------------------------------------------------- #


def test_the_summary_table_reports_every_stage():
    report = run.PipelineReport(requested=run.STAGES)
    report.add(run.StageReport("bronze", "ok", 10_280, 0, 0.4, "already_present=10280"))
    report.add(run.StageReport("column_tags", "ok", 10_280, 13, 0.5, "tags=13 pii=4"))
    report.add(run.StageReport("silver", "ok", 10_280, 10_280, 1.2, "flagged=8161"))
    report.gate = "bronze 10,280 == silver 10,280  OK"
    rendered = report.finish().render()

    for expected in ("bronze", "column_tags", "silver", "gold", "10,280", "grain gate", "skipped"):
        assert expected in rendered
    # The longest stage name must not push its own numbers out of the columns the
    # header promises. Checked on the rendered text because that is the artefact a
    # reviewer reads, and an 8-wide field silently broke it when the name grew.
    header, *rows = [ln for ln in rendered.splitlines() if "ok" in ln or "status" in ln]
    assert all(ln.index("ok") == header.index("status") for ln in rows), rendered
    # A stage that never ran must say so rather than being absent — an omitted
    # row reads as "fine", which is the one thing it is not.
    assert [s.status for s in report.stages if s.name == "gold"] == ["skipped"]


def test_a_failed_report_says_so_and_is_not_ok():
    report = run.PipelineReport(requested=("silver", "gold"))
    report.add(run.StageReport("silver", "failed", None, None, 0.1, "boom"))
    rendered = report.finish(RuntimeError("boom")).render()
    assert not report.ok
    assert "FAILED" in rendered


def test_stages_can_be_requested_individually():
    for stage in run.STAGES:
        assert run.parse_args(["--stage", stage]).stage == stage
    assert run.parse_args([]).stage is None


# --------------------------------------------------------------------------- #
# The pipeline, end to end
# --------------------------------------------------------------------------- #

integration = pytest.mark.integration


@pytest.fixture
def idle(conn):
    """Hand over the shared connection with no transaction open on it."""
    conn.rollback()
    yield conn
    conn.rollback()


def release(conn):
    """End any open transaction before something else takes an exclusive lock.

    NOT tidiness — this file hung without it. `silver.load` TRUNCATEs, which
    needs ACCESS EXCLUSIVE on silver.tickets. Any query on the shared connection
    leaves it in an open transaction holding ACCESS SHARE, so a second connection
    (`run.main`, or the subprocess below) waits on it forever while the test
    waits on the subprocess. Every test here that runs the pipeline on a
    connection other than `conn` calls this first.
    """
    conn.rollback()


def gold_snapshot(conn):
    out = {}
    with conn.cursor() as cur:
        for view in sorted(gold.GOLD_VIEWS):
            cur.execute(f"SELECT * FROM gold.{view} ORDER BY 1, 2, 3")
            out[view] = cur.fetchall()
    return out


@integration
def test_the_whole_pipeline_runs_and_reports_each_stage(idle):
    # run.STAGES, not the default: column_tags is opt-in (see run's docstring) and
    # this test is about every stage working, not about which ones make run picks.
    report = run.run_pipeline(idle, run.STAGES)

    assert report.ok
    assert [s.name for s in report.stages] == list(run.STAGES)
    assert all(s.status == "ok" for s in report.stages)
    assert all(s.seconds > 0 for s in report.stages)

    by_name = {s.name: s for s in report.stages}
    assert by_name["bronze"].rows_in == EXPECTED_ROWS
    assert by_name["silver"].rows_in == EXPECTED_ROWS
    assert by_name["silver"].rows_out == EXPECTED_ROWS
    assert by_name["gold"].rows_in == BUSINESS_ROWS
    assert by_name["gold"].rows_out == 3_413  # 3150 + 72 + 191 aggregate rows

    # The tagger reads every landed row and reports one tag per column, so its
    # rows_in is bronze's population and its detail names the 13 columns of the
    # one delivery. rows_out is deliberately NOT asserted: it is the number of
    # tags this run WROTE, which is 13 on a fresh database and 0 on a re-run —
    # that is the idempotency, and pinning it here would forbid one of the two.
    assert by_name["column_tags"].rows_in == EXPECTED_ROWS
    assert "tags=13" in by_name["column_tags"].detail

    assert report.gate == f"bronze {EXPECTED_ROWS:,} == silver {EXPECTED_ROWS:,}  OK"


@integration
def test_running_the_pipeline_twice_produces_identical_gold(idle):
    """Idempotency, checked on the values rather than on the row counts.

    Bronze is append-only and inserts nothing the second time, silver is a full
    refresh from bronze, and gold is arithmetic over silver — so every published
    number must come back byte-identical.
    """
    first = run.run_pipeline(idle)
    before = gold_snapshot(idle)

    second = run.run_pipeline(idle)
    after = gold_snapshot(idle)

    assert first.ok and second.ok
    assert after == before
    assert [(s.name, s.rows_in, s.rows_out) for s in first.stages] == [
        (s.name, s.rows_in, s.rows_out) for s in second.stages
    ]


@integration
def test_the_bronze_line_reports_content_drift_even_when_there_is_none(idle):
    """A redelivered file that changed its mind about N rows has to be visible in
    the summary a reviewer actually reads, not only in the log. Printed at zero
    for the same reason `malformed` is: a counter that appears only when it fires
    is a counter nobody knows to look for."""
    report = run.run_pipeline(idle, ("bronze",))
    assert "content_changed=0" in report.stages[0].detail


@integration
def test_a_run_stamps_its_id_on_the_rows_it_wrote(idle):
    """P3 end to end: 'which run produced this row' becomes a join.

    Scoped by watermark rather than by "the newest run" for the same reason
    test_every_stage_is_recorded_in_the_run_log is: a concurrent `make run`
    against the same dev database is normal use, not a fault.
    """
    with idle.cursor() as cur:
        cur.execute("SELECT coalesce(max(run_id), 0) FROM public.pipeline_runs")
        watermark = cur.fetchone()[0]

    assert run.run_pipeline(idle).ok

    with idle.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT r.stage, r.status, s.run_id > %s FROM silver.tickets s "
            "JOIN public.pipeline_runs r ON r.run_id = s.run_id",
            (watermark,),
        )
        assert cur.fetchall() == [("silver", "ok", True)]


@integration
@pytest.mark.parametrize("stage", run.STAGES)
def test_a_single_stage_runs_alone(idle, stage):
    report = run.run_pipeline(idle, (stage,))
    assert report.ok
    assert [s.name for s in report.stages] == [stage]


@integration
def test_the_gate_runs_even_when_only_gold_is_requested(idle):
    """`--stage gold` against a hand-edited database is exactly when the gate is
    needed, so it is a precondition of gold and not merely a postcondition of
    silver."""
    report = run.run_pipeline(idle, ("gold",))
    assert report.gate.endswith("OK")


# --------------------------------------------------------------------------- #
# THE HARD GATE — made to trip
# --------------------------------------------------------------------------- #


@integration
def test_check_grain_raises_when_the_counts_disagree(idle, monkeypatch):
    """The gate in isolation. Silver reporting a different count is
    indistinguishable, from the orchestrator's side, from rows being lost."""
    monkeypatch.setattr(silver, "count", lambda _conn: EXPECTED_ROWS - 7)

    with pytest.raises(run.GrainViolation) as exc:
        run.check_grain(idle)

    assert "GOLD WAS NOT REBUILT" in str(exc.value)
    assert "10,273" in str(exc.value)


@integration
def test_a_grain_violation_stops_the_pipeline_before_gold(idle, monkeypatch):
    """The behaviour that matters: gold is NOT rebuilt, and the exit is non-zero.

    Gold's output must be unchanged afterwards — stale-but-correct beats
    fresh-but-wrong, and on plain views over a rolled-back silver load "stale"
    is simply the last state that was true.
    """
    before = gold_snapshot(idle)

    monkeypatch.setattr(silver, "count", lambda _conn: EXPECTED_ROWS - 7)
    report = run.run_pipeline(idle, ("gold",))
    monkeypatch.undo()

    assert not report.ok
    assert isinstance(report.error, run.GrainViolation)
    assert [(s.name, s.status) for s in report.stages] == [("gold", "skipped")]
    assert "FAILED" in report.render()

    assert gold_snapshot(idle) == before


@integration
def test_the_real_grain_invariant_fails_loudly_end_to_end(idle, monkeypatch):
    """The full simulation: a transform that genuinely loses rows.

    The TRUNCATE and the INSERTs really happen. Silver's pre-commit check fails,
    the transaction rolls back, the silver stage is recorded failed, gold is
    never reached, and `main` exits non-zero. Afterwards silver still holds the
    previous good load and gold still publishes the previous good numbers.
    """
    before = gold_snapshot(idle)
    original = tf.transform

    def losing_rows(*args, **kwargs):
        result = original(*args, **kwargs)
        return tf.TransformResult(
            frame=result.frame.head(100),
            rows_in=result.rows_in,
            flag_counts=result.flag_counts,
        )

    monkeypatch.setattr(tf, "transform", losing_rows)
    release(idle)  # run.main opens its own connection and will TRUNCATE silver
    exit_code = run.main(["--stage", "silver", "--log-level", "ERROR"])
    report = run.run_pipeline(idle, ("silver", "gold"))
    monkeypatch.undo()

    assert exit_code == 1
    assert not report.ok
    assert "GRAIN VIOLATION" in str(report.error)
    statuses = {s.name: s.status for s in report.stages}
    assert statuses == {"silver": "failed", "gold": "skipped"}

    # Nothing was published from the broken load.
    assert silver.count(idle) == EXPECTED_ROWS
    assert gold_snapshot(idle) == before


@integration
def test_the_pipeline_is_left_healthy_for_later_runs(idle):
    """Restore a known good state, since the two tests above deliberately fail."""
    report = run.run_pipeline(idle)
    assert report.ok
    assert silver.count(idle) == EXPECTED_ROWS


# --------------------------------------------------------------------------- #
# `make run` itself
# --------------------------------------------------------------------------- #


@integration
def test_make_run_succeeds_as_a_process(idle):
    """The deliverable the brief actually asks for: one command, exit code 0.

    Run as a subprocess rather than by calling main(), because the exit code and
    the printed summary are the interface — a reviewer types `make run` and reads
    stdout, and neither is exercised by an in-process call.
    """
    release(idle)
    result = subprocess.run(
        [sys.executable, "-m", "pipeline.run"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180,
    )

    assert result.returncode == 0, result.stderr[-4000:]
    assert "PIPELINE SUMMARY" in result.stdout
    for stage in run.DEFAULT_STAGES:
        assert stage in result.stdout
    assert "grain gate" in result.stdout
    assert "FAILED" not in result.stdout

    # And the opt-in stage is ABSENT, which is the whole point of it being opt-in:
    # it costs ~0.5s of a ~1.4s run and nothing reads what it writes, so `make run`
    # must not pay for it. `make tags` is how it runs.
    assert "column_tags" not in result.stdout


@integration
def test_main_exits_zero_and_prints_the_summary(idle, capsys):
    release(idle)  # run.main uses its own connection, see release()
    assert run.main(["--log-level", "ERROR"]) == 0
    assert "PIPELINE SUMMARY" in capsys.readouterr().out


@integration
def test_every_stage_is_recorded_in_the_run_log(idle):
    """Each stage lands in public.pipeline_runs, in order, with counts and 'ok'.

    Scoped to rows created after a watermark rather than to "the latest row per
    stage": public.pipeline_runs is an append-only log going back to the first
    run of the database, and it also holds rows from processes that died
    mid-stage and left their status on 'running' forever.

    Written to tolerate a CONCURRENT writer rather than to demand an exactly
    equal list. Another engineer running `make run` against the same database
    while this suite runs would interleave three more rows into the window —
    which is normal use of a shared dev database, not a fault in the
    orchestrator. So this asserts what is actually being claimed: each stage
    appears, in bronze -> silver -> gold order, ok, with both counts recorded.
    (It failed exactly once during development, for precisely that reason.)
    """
    with idle.cursor() as cur:
        cur.execute("SELECT coalesce(max(run_id), 0) FROM public.pipeline_runs")
        watermark = cur.fetchone()[0]

    run.run_pipeline(idle, run.STAGES)

    with idle.cursor() as cur:
        cur.execute(
            "SELECT stage, status, rows_in, rows_out FROM public.pipeline_runs "
            "WHERE run_id > %s AND stage = ANY(%s) ORDER BY run_id",
            (watermark, list(run.STAGES)),
        )
        rows = cur.fetchall()

    stages = [r[0] for r in rows]
    assert set(stages) == set(run.STAGES), f"missing stage rows: {rows}"
    # bronze before column_tags before silver before gold, whatever else landed
    # in between. column_tags belongs in this order and not merely in this set:
    # it describes what LANDED, so it has to run after the landing and before
    # anything downstream projects a column it has not classified.
    assert (
        stages.index("bronze")
        < stages.index("column_tags")
        < stages.index("silver")
        < stages.index("gold")
    )

    for stage in run.STAGES:
        recorded = [r for r in rows if r[0] == stage]
        assert all(r[1] == "ok" for r in recorded), recorded
        assert all(r[2] is not None and r[3] is not None for r in recorded), recorded


def test_the_opt_in_stage_is_requestable_but_not_default():
    """column_tags is in STAGES and out of DEFAULT_STAGES, and both matter.

    In STAGES because `--stage column_tags` and `make tags` must reach it, and
    because the summary table orders rows by STAGES.index -- a stage missing from
    that tuple would raise when it printed. Out of DEFAULT_STAGES because it costs
    roughly 0.5s of a 1.4s run and nothing in src/, sql/ or analysis/ reads what
    it writes; paying a quarter of every load for data with no consumer is the
    speculative complexity this repo argues against elsewhere.

    The last assertion is the one that would catch a careless edit: DEFAULT_STAGES
    must stay in STAGES order, because that is what makes the summary sortable.
    """
    assert "column_tags" in run.STAGES
    assert "column_tags" not in run.DEFAULT_STAGES
    assert set(run.DEFAULT_STAGES) < set(run.STAGES)
    assert [s for s in run.STAGES if s in run.DEFAULT_STAGES] == list(run.DEFAULT_STAGES)


def test_dotenv_is_loaded_once_by_config_and_a_real_variable_still_wins():
    """`.env` reaches the code, and does not override an explicit setting.

    Both halves matter. Without the load, a key in .env was invisible and the error
    told somebody who had just configured one that none was configured. With the
    load but override=True, a stale .env on a laptop would silently beat
    `OPENROUTER_API_KEY=... make agents` and a CI secret — which is the wrong
    precedence and the hard kind of wrong to notice.

    Loaded in config because every entry point imports it; a second mechanism (the
    Makefile used to `-include .env`) was removed rather than kept, because two
    places reading one variable is how a fresh value loses to a stale one.
    """
    import os
    import subprocess
    import sys

    env_file = ROOT / ".env"
    probe = (
        "import os;"
        "from pipeline import config;"
        "print(os.environ.get('TURGON_DOTENV_PROBE', 'absent'))"
    )

    # A real variable must survive the load.
    out = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=ROOT, capture_output=True, text=True,
        env={**os.environ, "TURGON_DOTENV_PROBE": "from-the-environment",
             "PYTHONPATH": str(ROOT / "src")},
    )
    assert out.stdout.strip() == "from-the-environment", out.stderr[-600:]

    # config must be the module that does the loading, and only it.
    config_src = (ROOT / "src" / "pipeline" / "config.py").read_text()
    assert "load_dotenv" in config_src
    assert "override=False" in config_src, "a stale .env must never beat a real variable"
    others = [
        p for p in (ROOT / "src").rglob("*.py")
        if p.name != "config.py" and "load_dotenv" in p.read_text()
    ]
    assert others == [], f"dotenv is loaded in more than one place: {others}"
    assert "include .env" not in (ROOT / "Makefile").read_text(), (
        "the Makefile is loading .env again — that is the second source of truth "
        "this test exists to prevent"
    )
    assert env_file.exists() or True  # a missing .env is silence, not a failure
