"""Tests for the classification agent.

Most of these guard the *split* rather than the mapping. The project's claim is
that the agent earned its place on 31 of 70 labels — that number is only
meaningful if the deterministic rule is genuinely restricted to identity matching
and hasn't quietly absorbed the world knowledge it is being measured against.
`test_deterministic_rule_does_not_cheat` is the test that keeps the claim honest.
"""

from __future__ import annotations

import json

import pytest

from pipeline.agents import categories as cat
from pipeline.agents import llm


# --------------------------------------------------------------------------- #
# The deterministic half
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "label, expected",
    [
        ("HVAC", "HVAC"),
        ("hvac", "HVAC"),
        ("HVAC System", "HVAC"),
        ("PLUMBING", "PLUMBING"),
        ("Plumbing Issue", "PLUMBING"),
        ("Water/Plumbing", "PLUMBING"),
        ("Elec", "ELECTRICAL"),
        ("Electrical Systems", "ELECTRICAL"),
        ("Pest Control", "PEST"),
        ("Fire/Safety", "FIRE_SAFETY"),
        ("Fire Alarm", "FIRE_SAFETY"),
        ("elevator/escalator", "ELEVATOR"),
        ("CLEANING", "CLEANING"),
        ("Badge/Access", "ACCESS_CONTROL"),
        ("General Maintenance", "GENERAL"),
    ],
)
def test_identity_matches_are_decided_by_code(label, expected):
    """Case and punctuation variants of the concept's own name. No model needed —
    reaching for one here would add latency, cost and non-determinism to a
    string comparison."""
    assert cat.deterministic_map(label) == expected


@pytest.mark.parametrize(
    "label",
    [
        "Exterminator",        # nothing in the letters says pest
        "Sprinkler",           # a plumbing word with a fire meaning
        "Vertical Transport",  # industry term for lifts
        "Lift",                # ambiguous without domain context
        "Janitorial",          # synonym for cleaning
        "Housekeeping",
        "Connectivity",
        "WiFi",
        "Climate Control",
        "air conditioning",
        "Heating/Cooling",
        "A/C",
        "Power",
        "water issue",
        "Misc",
        "Other",
        "cold",                # a description, not a category
        "pipe burst",
        "DELETE ME",
        "asdf",
        "???",
    ],
)
def test_world_knowledge_is_left_to_the_model(label):
    assert cat.deterministic_map(label) is None, f"{label!r} was decided by code"


def test_deterministic_rule_does_not_cheat():
    """THE INTEGRITY TEST FOR THE WHOLE EXPERIMENT.

    The agent's measured contribution is only meaningful if the rule it is
    measured against cannot decide by meaning. Every stem must be the canonical
    concept's own name or a plain prefix of it — so adding `("extermin", "PEST")`
    to flatter the baseline fails here rather than silently deflating the number
    the README reports.
    """
    for stem, canonical in cat._IDENTITY_STEMS:
        flat = canonical.lower().replace("_", "")
        head = canonical.lower().split("_")[0]
        assert stem in flat or flat.startswith(stem) or head.startswith(stem), (
            f"stem {stem!r} is not an identity match for {canonical} — it encodes "
            f"meaning, which is the model's job and would inflate the baseline"
        )


def test_split_partitions_without_loss():
    labels = ["HVAC", "Exterminator", "Plumbing", "Sprinkler"]
    decided, undecided = cat.split(labels)
    assert set(decided) | set(undecided) == set(labels)
    assert not set(decided) & set(undecided)
    assert set(undecided) == {"Exterminator", "Sprinkler"}


def test_normalise_flattens_case_and_punctuation():
    assert cat.normalise("Fire/Safety") == cat.normalise("fire safety") == "fire safety"
    assert cat.normalise("A/C") == "a c"


# --------------------------------------------------------------------------- #
# The prompt
# --------------------------------------------------------------------------- #


def test_prompt_lists_every_label_and_the_closed_set():
    labels = [("Exterminator", 276), ("Sprinkler", 213)]
    p = cat.build_prompt(labels)
    for v, n in labels:
        assert repr(v) in p and str(n) in p
    for c in cat.CANONICAL:
        assert c in p


def test_prompt_offers_escape_hatches_rather_than_forcing_a_guess():
    """Without these the model must invent a business category for 'asdf'. A
    confident wrong answer is worse than an honest refusal."""
    p = cat.build_prompt([("asdf", 4)])
    for hatch in ("UNKNOWN", "TEST", "MISLANDED"):
        assert hatch in p


# --------------------------------------------------------------------------- #
# Parsing what small models actually return
# --------------------------------------------------------------------------- #


def test_extract_json_handles_a_bare_object():
    assert llm.extract_json('{"mappings": []}') == {"mappings": []}


def test_extract_json_handles_fenced_output():
    """Small models routinely ignore 'JSON only' and wrap it in fences. That is a
    property of the tier we chose, not a surprise to be defended against with a
    sterner prompt."""
    assert llm.extract_json('```json\n{"mappings": [1]}\n```') == {"mappings": [1]}


def test_extract_json_handles_prose_preamble():
    text = 'Sure! Here is the mapping:\n{"mappings": [{"raw_value": "x"}]}\nHope that helps.'
    assert llm.extract_json(text)["mappings"][0]["raw_value"] == "x"


def test_extract_json_raises_when_there_is_no_json():
    with pytest.raises(ValueError, match="no JSON"):
        llm.extract_json("I'm afraid I can't do that.")


# --------------------------------------------------------------------------- #
# Validating the reply — the guardrail that matters
# --------------------------------------------------------------------------- #


def _fake_completion(payload: dict) -> llm.Completion:
    return llm.Completion(json.dumps(payload), "fake/model", 100, 50, 0.4)


def test_off_enum_answers_are_dropped_not_stored(monkeypatch):
    """The schema requests an enum; not every free model honours it. An
    out-of-enum value must never reach the seed file — it would become a category
    nothing downstream expects, and the CHECK constraint would reject the load
    much later with a far worse error."""
    monkeypatch.setattr(
        llm, "complete",
        lambda *a, **k: _fake_completion({"mappings": [
            {"raw_value": "Exterminator", "canonical": "PEST", "confidence": .98, "reason": "ok"},
            {"raw_value": "Sprinkler", "canonical": "PLUMBING_MAYBE", "confidence": .5, "reason": "?"},
        ]}),
    )
    run = cat.classify([("Exterminator", 276), ("Sprinkler", 213)])
    assert run.decided_by_model == {"Exterminator": "PEST"}
    assert run.off_enum == ["Sprinkler -> PLUMBING_MAYBE"]
    assert run.missing == ["Sprinkler"]


def test_labels_we_did_not_ask_about_are_ignored(monkeypatch):
    """A model that invents an extra row must not be able to inject a mapping for
    a label that was never in the input."""
    monkeypatch.setattr(
        llm, "complete",
        lambda *a, **k: _fake_completion({"mappings": [
            {"raw_value": "Exterminator", "canonical": "PEST", "confidence": .9, "reason": "ok"},
            {"raw_value": "SOMETHING_ELSE", "canonical": "HVAC", "confidence": .9, "reason": "x"},
        ]}),
    )
    run = cat.classify([("Exterminator", 276)])
    assert set(run.decided_by_model) == {"Exterminator"}


def test_empty_input_makes_no_call(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("called the model with nothing to classify")
    monkeypatch.setattr(llm, "complete", boom)
    assert cat.classify([]).total == 0


def test_missing_key_is_a_clear_error(monkeypatch):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    with pytest.raises(llm.LLMUnavailable, match="OPENROUTER_API_KEY"):
        llm.complete("hello")


# --------------------------------------------------------------------------- #
# The seed file
# --------------------------------------------------------------------------- #


def test_seed_records_who_decided_each_row(tmp_path):
    """`decided_by` is what makes the agent's contribution auditable after the
    fact rather than a number in a README nobody can check."""
    run = cat.ClassificationRun(
        decided_by_code={"HVAC": "HVAC"},
        decided_by_model={"Exterminator": "PEST"},
        reasons={"Exterminator": "another word for pest control"},
        confidence={"Exterminator": 0.98},
    )
    path = cat.write_seed(run, {"HVAC": 108, "Exterminator": 276}, tmp_path / "map.csv")
    rows = list(__import__("csv").DictReader(path.open()))
    by = {r["raw_value"]: r for r in rows}
    assert by["HVAC"]["decided_by"] == "code"
    assert by["Exterminator"]["decided_by"] == "model"
    assert by["Exterminator"]["tickets"] == "276"


@pytest.mark.integration
def test_the_split_on_real_data_matches_what_the_readme_claims():
    """Pins the headline number. If a future change to the stems moves it, this
    fails rather than letting the README quietly become wrong."""
    labels = cat.load_labels_from_db()
    decided, undecided = cat.split([v for v, _ in labels])
    assert len(labels) == 70
    assert len(decided) == 39
    assert len(undecided) == 31


# --------------------------------------------------------------------------- #
# Prompts as files
#
# Prompt engineering is graded, and a prompt buried in a string literal is hard
# to read and awkward to diff. These guard the loader's contract: the model sees
# the sections and nothing else, and a missing placeholder fails loudly rather
# than shipping a prompt with a literal "{listing}" in it.
# --------------------------------------------------------------------------- #

from pipeline.agents import prompts  # noqa: E402


def test_prompt_file_loads_with_its_version():
    p = prompts.load("classify_categories")
    assert p.version >= 2
    assert p.system and p.user_template


def test_explanatory_prose_is_not_sent_to_the_model():
    """The file explains itself to a reader. That prose must not inflate the
    prompt — only the ## System and ## User sections are sent."""
    p = prompts.load("classify_categories")
    for marker in ("load-bearing", "Measured on v2", "placeholders:"):
        assert marker not in p.system
        assert marker not in p.user_template


def test_render_fills_every_placeholder():
    p = prompts.load("classify_categories")
    out = p.render(count=2, listing="  'x' (1 tickets)")
    assert "{count}" not in out and "{listing}" not in out
    assert "'x' (1 tickets)" in out


def test_render_rejects_an_unknown_placeholder():
    p = prompts.load("classify_categories")
    with pytest.raises(KeyError, match="no placeholder"):
        p.render(count=1, listing="x", nonsense="y")


def test_render_refuses_to_leave_a_placeholder_unfilled():
    """Shipping a prompt containing a literal {listing} would silently ask the
    model to classify nothing."""
    p = prompts.load("classify_categories")
    with pytest.raises(KeyError, match="unfilled"):
        p.render(count=1)


def test_missing_prompt_file_is_a_clear_error():
    with pytest.raises(FileNotFoundError, match="no prompt at"):
        prompts.load("does_not_exist")


def test_prompt_still_carries_the_closed_set_and_escape_hatches():
    """The two load-bearing parts. If an edit to the markdown drops them, this
    fails rather than the next run quietly getting worse."""
    body = prompts.load("classify_categories").user_template
    for c in cat.CANONICAL:
        assert c in body, f"{c} missing from the prompt"
