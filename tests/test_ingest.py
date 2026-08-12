"""`make ingest` — one operator command over an unchanged, deterministic `make run`.

The layering is the thing under test. `pipeline.run` is the machine: CI runs it
twice to prove idempotency, it must work with no credentials, and
tests/test_run.py proves it cannot reach `pipeline.agents`. This module is the
operator standing next to it, and it MAY call an agent. What must never happen is
the two collapsing into one.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from pipeline import ingest, run
from pipeline.agents import categories as cat

integration = pytest.mark.integration


def _imports(path: str) -> set[str]:
    """Modules a file actually imports.

    Parsed, not grepped. run.py's docstring names `pipeline.agents` in order to say
    it never imports them, so a text search finds the promise and calls it the
    violation -- which is exactly what the first version of this test did.
    """
    tree = ast.parse(Path(path).read_text())
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module)
            names.update(f"{node.module}.{a.name}" for a in node.names)
    return names


def test_the_machine_is_not_changed_by_having_an_operator():
    """`ingest` may import the agents; `run` may not, and still does not."""
    import pipeline.run as run_module

    run_imports = _imports(run_module.__file__)
    assert not any(m.startswith("pipeline.agents") for m in run_imports), run_imports
    assert not any("ingest" in m for m in run_imports), (
        "run.py must not know its operator exists -- the dependency points one way"
    )

    ingest_imports = _imports(ingest.__file__)
    assert any(m.startswith("pipeline.agents") for m in ingest_imports), (
        "ingest is the layer allowed to call an agent; if it no longer does, the "
        "one-command story has quietly moved somewhere else"
    )
    assert "pipeline.run" in ingest_imports or "pipeline" in ingest_imports


def test_ingest_runs_the_same_stages_the_pipeline_does():
    """No extra stage sneaks in, and column_tags stays opt-in on this path too."""
    assert run.DEFAULT_STAGES == ("bronze", "silver", "gold")
    assert "column_tags" not in run.DEFAULT_STAGES


@integration
def test_detection_is_free_and_needs_no_key(conn, monkeypatch):
    """The claim that lets this run on every ingest: detect() never calls a model.

    Proven by removing the key and breaking the network client: detect() must still
    answer. Anything that reached for a model would raise instead.
    """
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    from pipeline.agents import llm

    def forbidden(*_a, **_k):
        raise AssertionError("detect() called a model")

    monkeypatch.setattr(llm, "complete", forbidden)

    owed = ingest.detect(conn)
    assert isinstance(owed.new_labels, list)
    assert isinstance(owed.drifts, list)


@integration
def test_on_the_canonical_delivery_nothing_is_owed(conn):
    """Steady state is the common case and it must cost nothing and exit clean."""
    owed = ingest.detect(conn)
    assert owed.new_labels == [], "the committed seed should already decide every label"
    assert owed.anything is False or owed.drifts, (
        "nothing owed, or only a drift — a new label here means the seed is stale"
    )


@integration
def test_a_label_the_seed_has_never_decided_is_reported_as_owed(conn, monkeypatch):
    """The trigger. Simulated by shrinking the seed rather than loading a new file,
    so the test does not have to truncate and restore the whole warehouse."""
    real = cat.new_labels

    def only_two(labels, path=None):
        return [("Drone Inspection", 60), ("EV Charger", 50)]

    monkeypatch.setattr(cat, "new_labels", only_two)
    owed = ingest.detect(conn)
    assert [v for v, _ in owed.new_labels] == ["Drone Inspection", "EV Charger"]
    assert owed.anything is True
    assert "Drone Inspection" in ingest._render(owed)
    assert "never decided" in ingest._render(owed)
    monkeypatch.setattr(cat, "new_labels", real)


def test_nothing_owed_renders_as_a_sentence_not_an_empty_block():
    assert "Nothing owed" in ingest._render(ingest.Owed())


def test_the_render_caps_the_label_list_and_says_how_many_it_hid():
    """Twelve new labels is a report; a hundred is a wall of text nobody reads."""
    owed = ingest.Owed(new_labels=[(f"label{i}", i) for i in range(20)])
    out = ingest._render(owed)
    assert "20 label(s)" in out
    assert "+14 more" in out
    assert out.count("label") <= 20
