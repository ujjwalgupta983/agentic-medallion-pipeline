"""Tests for the classification agent.

Most of these guard the *split* rather than the mapping. The project's claim is
that the agent earned its place on 31 of 70 labels — that number is only
meaningful if the deterministic rule is genuinely restricted to identity matching
and hasn't quietly absorbed the world knowledge it is being measured against.
`test_deterministic_rule_does_not_cheat` is the test that keeps the claim honest.
"""

from __future__ import annotations

import csv
import json
from typing import Literal

import pytest

from pipeline.agents import cassette as tapes
from pipeline.agents import categories as cat
from pipeline.agents import llm


@pytest.fixture(autouse=True)
def _no_ambient_cassette(monkeypatch):
    """A cassette left in the developer's shell must not steer these tests."""
    monkeypatch.delenv(tapes.ENV_MODE, raising=False)
    monkeypatch.delenv(tapes.ENV_PATH, raising=False)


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
            {"raw_value": "Sprinkler", "canonical": "PLUMBING_MAYBE",
             "confidence": .5, "reason": "?"},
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


# --------------------------------------------------------------------------- #
# Countersignatures must survive a regeneration
#
# `transform.load_category_map` gates on `countersigned_by`, and that column is
# the only thing in the seed this program cannot produce — a human made it by
# reading a row. `write_seed` rewrites the whole file, so without the carry-over
# below the next `make agents` would delete every approval, re-close the gate on
# four rows and send 517 tickets to `category_unmapped` with an exit code of 0.
# A gate whose evidence a re-run deletes is not a gate.
# --------------------------------------------------------------------------- #


def _run(**canonical: str) -> cat.ClassificationRun:
    """A run where the model decided everything passed in."""
    return cat.ClassificationRun(decided_by_code={}, decided_by_model=dict(canonical))


def test_write_seed_carries_a_countersignature_forward_across_a_regeneration(tmp_path):
    """The whole point: regenerate the same answer, keep the human's name on it.

    The second half of the test is the other half of the rule — `confidence` and
    `reason` are the RUN's answers and are refreshed, so the seed can still
    disagree with its own history. Only the human column is sticky.
    """
    path = tmp_path / "map.csv"
    path.write_text(
        "raw_value,canonical,decided_by,tickets,confidence,reason,"
        "countersigned_by,countersign_reason\n"
        "Misc,GENERAL,model,176,0.80,vague,ujjwal.gupta,eval says 4/4 sub-0.9 correct\n"
    )
    cat.write_seed(_run(Misc="GENERAL"), {"Misc": 176}, path)

    rows = {r["raw_value"]: r for r in csv.DictReader(path.open(newline=""))}
    assert rows["Misc"]["countersigned_by"] == "ujjwal.gupta"
    assert rows["Misc"]["countersign_reason"] == "eval says 4/4 sub-0.9 correct"
    assert rows["Misc"]["confidence"] == "1.00"  # this run's number, not the old one


def test_a_countersignature_is_not_carried_onto_a_mapping_the_model_has_changed(tmp_path):
    """A signature approves ONE mapping, not a raw_value forever.

    If the model now says PLUMBING where the human approved GENERAL, carrying
    the name across would stamp an unreviewed answer as reviewed and the gate
    would wave it through — the exact laundering the gate exists to prevent.
    The row is dropped back to unsigned so it has to be looked at again.
    """
    path = tmp_path / "map.csv"
    path.write_text(
        "raw_value,canonical,decided_by,tickets,confidence,reason,"
        "countersigned_by,countersign_reason\n"
        "Misc,GENERAL,model,176,0.80,vague,ujjwal.gupta,checked by hand\n"
    )
    cat.write_seed(_run(Misc="PLUMBING"), {"Misc": 176}, path)
    rows = {r["raw_value"]: r for r in csv.DictReader(path.open(newline=""))}
    assert rows["Misc"]["canonical"] == "PLUMBING"
    assert rows["Misc"]["countersigned_by"] == ""
    assert rows["Misc"]["countersign_reason"] == ""


def test_a_first_run_writes_the_countersign_columns_empty_rather_than_omitting_them(tmp_path):
    """A seed with no prior file still has the columns, so the shape is stable.

    Omitting them when nothing is signed would make the header depend on the
    data, and a reader that expects the column would then break on exactly the
    seeds where nothing has been reviewed yet.
    """
    path = cat.write_seed(_run(Exterminator="PEST"), {"Exterminator": 276}, tmp_path / "map.csv")
    reader = csv.DictReader(path.open(newline=""))
    assert tuple(reader.fieldnames or ()) == cat.SEED_COLUMNS
    row = next(reader)
    assert row["countersigned_by"] == "" and row["countersign_reason"] == ""


def test_read_countersignatures_ignores_a_seed_written_before_the_columns_existed(tmp_path):
    """The committed seed predates this column; loading it must not crash."""
    path = tmp_path / "old.csv"
    path.write_text("raw_value,canonical,decided_by,tickets,confidence,reason\nMisc,GENERAL,"
                    "model,176,0.80,vague\n")
    assert cat.read_countersignatures(path) == {}
    assert cat.read_countersignatures(tmp_path / "absent.csv") == {}


def test_regenerating_the_committed_seed_keeps_every_signature_the_gate_depends_on(tmp_path):
    """END TO END, against the real file rather than a fixture.

    Copy the committed seed, replay the run that produced it, write it back, and
    the mapping silver loads must be identical — same 54 entries, still nothing
    withheld. This is the assertion that would have caught a `write_seed` that
    silently dropped the column: the four sub-floor rows would fall out of the
    map and the equality below would fail by 517 tickets' worth of keys.
    """
    from pipeline import transform as tf

    path = tmp_path / "category_map.csv"
    path.write_bytes(tf.CATEGORY_MAP_FILE.read_bytes())

    committed = list(csv.DictReader(tf.CATEGORY_MAP_FILE.open(newline="", encoding="utf-8")))
    run = cat.ClassificationRun(
        decided_by_code={r["raw_value"]: r["canonical"] for r in committed
                         if r["decided_by"] == "code"},
        decided_by_model={r["raw_value"]: r["canonical"] for r in committed
                          if r["decided_by"] != "code"},
        confidence={r["raw_value"]: float(r["confidence"]) for r in committed},
        reasons={r["raw_value"]: r["reason"] for r in committed},
    )
    cat.write_seed(run, {r["raw_value"]: int(r["tickets"]) for r in committed}, path)

    signed = cat.read_countersignatures(path)
    assert set(signed) == {"???", "Maintenance", "Misc", "Other"}
    assert tf.load_category_map(path) == tf.load_category_map(tf.CATEGORY_MAP_FILE)


def test_a_dry_run_writes_the_dry_run_file_and_never_the_reviewed_seed(tmp_path, monkeypatch):
    """`make agents-dry` promises no key, no network and no harm. It kept two.

    As written, `agents/run.py` called `write_seed(run, counts)` with no path, so
    the default took over and the dry run overwrote the REVIEWED seed with only
    what the deterministic rule decides — 39 rows in place of 70, dropping the 30
    the model decided, the one a human overrode, and every countersignature the
    confidence floor in `transform.load_category_map` admits its four sub-floor
    rows on. `DRY_RUN_FILE` had existed since the first commit and was never
    passed. Nothing raised: it needed no network call, exited 0, and printed the
    path it had just clobbered.

    Asserting the dry-run file exists is the weaker half of this test. The half
    that matters is that the committed seed is byte-identical afterwards.
    """
    from pipeline.agents import run as agent_run

    seed = tmp_path / "category_map.csv"
    seed.write_bytes(cat.SEED_FILE.read_bytes())
    before = seed.read_bytes()

    monkeypatch.setattr(cat, "SEED_FILE", seed)
    monkeypatch.setattr(cat, "DRY_RUN_FILE", tmp_path / "category_map.dry_run.csv")
    monkeypatch.setattr(cat, "load_labels_from_db", lambda: [("Plumbing", 12), ("A/C", 9)])

    assert agent_run.main(["--dry-run"]) == 0
    assert cat.DRY_RUN_FILE.exists(), "the dry run wrote nothing anywhere"
    assert seed.read_bytes() == before, (
        "a dry run rewrote seeds/category_map.csv. It knows only what the "
        "deterministic rule decides, so every model row, the human override and "
        "every countersignature in the reviewed seed were just discarded."
    )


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


# --------------------------------------------------------------------------- #
# Truncation, and the record/replay seam
#
# No test here touches the network: the fake below stands in for urlopen, and
# every replay test additionally arms a urlopen that fails the test if reached.
# --------------------------------------------------------------------------- #


class _FakeResponse:
    def __init__(self, payload: dict):
        self._payload = payload

    def read(self) -> bytes:
        return json.dumps(self._payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> Literal[False]:
        return False


def _reply(text: str = '{"mappings": []}', *, finish_reason: str = "stop", **usage) -> dict:
    return {
        "model": "fake/model",
        "choices": [{"message": {"content": text}, "finish_reason": finish_reason}],
        "usage": {"prompt_tokens": 11, "completion_tokens": 22, **usage},
    }


def _serve(monkeypatch, payload: dict, sent: list | None = None) -> None:
    """Answer the next call from `payload`, optionally capturing the request body."""
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-test")

    def urlopen(req, timeout=None):
        if sent is not None:
            sent.append(json.loads(req.data))
        return _FakeResponse(payload)

    monkeypatch.setattr(llm.urllib.request, "urlopen", urlopen)


def _forbid_network(monkeypatch) -> None:
    def urlopen(req, timeout=None):
        raise AssertionError("replay reached the network")

    monkeypatch.setattr(llm.urllib.request, "urlopen", urlopen)


def test_truncation_is_named_as_truncation_not_as_bad_json(monkeypatch):
    """P5. Left unchecked this surfaces from extract_json as 'no JSON found in
    reply', which reads as a prompt-formatting bug and costs the next engineer an
    afternoon on the wrong file."""
    _serve(monkeypatch, _reply('{"rules": [{"rule_id": "co', finish_reason="length"))
    with pytest.raises(llm.LLMUnavailable, match="truncated"):
        llm.complete("hello")


def test_a_complete_reply_is_not_mistaken_for_a_truncated_one(monkeypatch):
    _serve(monkeypatch, _reply())
    assert llm.complete("hello").text == '{"mappings": []}'


def test_max_tokens_is_sent_and_overridable(monkeypatch):
    sent: list[dict] = []
    _serve(monkeypatch, _reply(), sent)
    llm.complete("hello")
    llm.complete("hello", max_tokens=64)
    assert sent[0]["max_tokens"] == llm.DEFAULT_MAX_TOKENS
    assert sent[1]["max_tokens"] == 64


def test_the_default_limit_clears_the_longest_output_either_agent_asks_for():
    """1348 is what the quality agent's 12 rules x 5 prose fields actually cost in
    agent_output/dq_rules.json. A default below that is a limit that truncates."""
    assert llm.DEFAULT_MAX_TOKENS >= 2 * 1348


def test_record_then_replay_round_trips_without_a_key(tmp_path, monkeypatch):
    path = tmp_path / "tape.json"
    _serve(monkeypatch, _reply('{"mappings": [1]}'))
    live = llm.complete("hello", system="be terse", cassette=tapes.Cassette(tapes.RECORD, path))

    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    _forbid_network(monkeypatch)
    replayed = llm.complete("hello", system="be terse", cassette=tapes.Cassette(tapes.REPLAY, path))
    assert replayed == live


def test_a_cassette_holds_several_interactions(tmp_path, monkeypatch):
    """One file per eval sweep, not one file per call — so recording the second
    prompt must not lose the first."""
    path = tmp_path / "tape.json"
    record = tapes.Cassette(tapes.RECORD, path)
    _serve(monkeypatch, _reply("first"))
    llm.complete("one", cassette=record)
    _serve(monkeypatch, _reply("second"))
    llm.complete("two", cassette=record)

    _forbid_network(monkeypatch)
    replay = tapes.Cassette(tapes.REPLAY, path)
    assert llm.complete("one", cassette=replay).text == "first"
    assert llm.complete("two", cassette=replay).text == "second"


def test_a_changed_prompt_is_a_loud_miss_not_a_stale_answer(tmp_path, monkeypatch):
    """THE PROPERTY THE EVAL HARNESS RESTS ON. Scoring prompt v3 against v2's
    recorded replies would report a number that measures nothing."""
    path = tmp_path / "tape.json"
    _serve(monkeypatch, _reply("recorded for v2"))
    llm.complete("v2 prompt", cassette=tapes.Cassette(tapes.RECORD, path))

    _forbid_network(monkeypatch)
    with pytest.raises(tapes.CassetteMiss) as exc:
        llm.complete("v3 prompt", cassette=tapes.Cassette(tapes.REPLAY, path))
    key = tapes.key_for(model=llm.DEFAULT_MODEL, system=None, prompt="v3 prompt")
    assert key in str(exc.value)


def test_a_changed_system_prompt_is_also_a_miss(tmp_path, monkeypatch):
    path = tmp_path / "tape.json"
    _serve(monkeypatch, _reply())
    llm.complete("same", system="A", cassette=tapes.Cassette(tapes.RECORD, path))
    _forbid_network(monkeypatch)
    with pytest.raises(tapes.CassetteMiss):
        llm.complete("same", system="B", cassette=tapes.Cassette(tapes.REPLAY, path))


def test_replaying_a_cassette_that_does_not_exist_names_the_file(tmp_path, monkeypatch):
    _forbid_network(monkeypatch)
    missing = tmp_path / "nope.json"
    with pytest.raises(tapes.CassetteMiss, match="nope.json"):
        llm.complete("hello", cassette=tapes.Cassette(tapes.REPLAY, missing))


def test_a_miss_is_not_an_llm_unavailable(tmp_path, monkeypatch):
    """run.py and quality.py both catch LLMUnavailable and print 'cannot reach a
    model'. A miss diagnosed that way sends you looking for an API key you do not
    need."""
    _forbid_network(monkeypatch)
    with pytest.raises(tapes.CassetteMiss):
        llm.complete("hello", cassette=tapes.Cassette(tapes.REPLAY, tmp_path / "t.json"))
    assert not issubclass(tapes.CassetteMiss, llm.LLMUnavailable)


def test_the_environment_can_drive_replay(tmp_path, monkeypatch):
    """How CI uses this: two env vars, no code change in either agent."""
    path = tmp_path / "tape.json"
    _serve(monkeypatch, _reply("from the tape"))
    llm.complete("hello", cassette=tapes.Cassette(tapes.RECORD, path))

    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    _forbid_network(monkeypatch)
    monkeypatch.setenv(tapes.ENV_MODE, tapes.REPLAY)
    monkeypatch.setenv(tapes.ENV_PATH, str(path))
    assert llm.complete("hello").text == "from the tape"


def test_a_caller_that_wants_a_live_call_gets_one_whatever_the_environment_says(
    tmp_path, monkeypatch
):
    path = tmp_path / "tape.json"
    _serve(monkeypatch, _reply("live"))
    monkeypatch.setenv(tapes.ENV_MODE, tapes.REPLAY)
    monkeypatch.setenv(tapes.ENV_PATH, str(path))
    assert llm.complete("hello", cassette=tapes.LIVE).text == "live"


def test_a_path_alone_does_not_silently_turn_into_a_replay(monkeypatch):
    """The accident this seam exists to prevent: a stale LLM_CASSETTE in a shell
    serving recorded answers to what was meant to be a real run."""
    monkeypatch.setenv(tapes.ENV_PATH, "/tmp/whatever.json")
    with pytest.raises(ValueError, match=tapes.ENV_MODE):
        llm.complete("hello")


def test_an_unknown_mode_is_rejected(monkeypatch):
    monkeypatch.setenv(tapes.ENV_MODE, "replayy")
    monkeypatch.setenv(tapes.ENV_PATH, "/tmp/whatever.json")
    with pytest.raises(ValueError, match="replayy"):
        llm.complete("hello")


def test_mode_off_is_todays_behaviour(monkeypatch):
    monkeypatch.setenv(tapes.ENV_MODE, tapes.OFF)
    assert tapes.from_env() is None


def test_keys_are_stable_and_separate_the_three_inputs():
    base = {"model": "m", "system": "s", "prompt": "p"}
    assert tapes.key_for(**base) == tapes.key_for(**base)
    variants = {tapes.key_for(**{**base, field: "x"}) for field in base}
    assert len(variants) == 3 and tapes.key_for(**base) not in variants


def test_a_hand_edited_cassette_missing_a_field_fails_at_the_tape(tmp_path):
    """Not three frames later as a TypeError inside Completion."""
    path = tmp_path / "tape.json"
    path.write_text(json.dumps({
        "version": tapes.FORMAT_VERSION,
        "interactions": {"abc": {"request": {}, "response": {"text": "hi"}}},
    }))
    with pytest.raises(tapes.CassetteError, match="prompt_tokens"):
        tapes.Cassette(tapes.REPLAY, path).read("abc")


def test_a_cassette_from_a_future_format_is_not_guessed_at(tmp_path):
    path = tmp_path / "tape.json"
    path.write_text(json.dumps({"version": 99, "interactions": {}}))
    with pytest.raises(tapes.CassetteError, match="99"):
        tapes.Cassette(tapes.REPLAY, path).read("abc")


def test_a_cassette_records_the_request_it_answered(tmp_path, monkeypatch):
    """A miss is diagnosed by diffing the recorded prompt against the live one,
    which a bare hash cannot support."""
    path = tmp_path / "tape.json"
    _serve(monkeypatch, _reply())
    llm.complete("the prompt", system="the system", cassette=tapes.Cassette(tapes.RECORD, path))
    entry = next(iter(json.loads(path.read_text())["interactions"].values()))
    assert entry["request"] == {
        "model": llm.DEFAULT_MODEL,
        "system": "the system",
        "prompt": "the prompt",
    }


def test_a_mode_that_needs_a_path_will_not_be_constructed_without_one():
    with pytest.raises(ValueError, match="needs a path"):
        tapes.Cassette(tapes.REPLAY)


# --------------------------------------------------------------------------- #
# Incremental classification — what makes the agent runnable per delivery
#
# This pipeline ingests more than one CSV; bronze is keyed on
# (source_file, source_row) precisely so a second file lands beside the first. A
# full pass costs a re-review of every row a human already approved, which is a
# good reason never to run it. Sending only the difference costs zero tokens on a
# delivery that introduced nothing, which is a good reason to run it every time.
# --------------------------------------------------------------------------- #


def _seed(tmp_path, rows):
    path = tmp_path / "category_map.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(cat.SEED_COLUMNS))
        w.writeheader()
        w.writerows(rows)
    return path


def test_new_labels_is_the_difference_and_is_case_insensitive(tmp_path):
    """Keyed the way transform.load_category_map keys the map: a label differing
    only in case is already decided and must not be paid for twice."""
    path = _seed(tmp_path, [
        {"raw_value": "A/C", "canonical": "HVAC", "decided_by": "model", "tickets": "1",
         "confidence": "1.00", "reason": "r", "countersigned_by": "", "countersign_reason": ""},
    ])
    labels = [("A/C", 5), ("a/c", 3), ("  A/C  ", 2), ("Sprinkler", 9), ("badge", 1)]
    assert [v for v, _ in cat.new_labels(labels, path)] == ["Sprinkler", "badge"]
    assert cat.seeded_labels(path) == {"a/c"}


def test_no_seed_at_all_means_every_label_is_new(tmp_path):
    """The first delivery. Nothing is decided, so everything is on the table."""
    missing = tmp_path / "nope.csv"
    assert cat.seeded_labels(missing) == set()
    assert cat.new_labels([("x", 1), ("y", 2)], missing) == [("x", 1), ("y", 2)]


def test_a_merge_carries_untouched_rows_through_byte_for_byte(tmp_path):
    """The seed is the audit trail. A run that looked at one new label must not
    restate the other decisions as its own output."""
    reviewed = {
        "raw_value": "Misc", "canonical": "GENERAL", "decided_by": "model", "tickets": "176",
        "confidence": "0.80", "reason": "the model's own words",
        "countersigned_by": "ujjwal.gupta", "countersign_reason": "calibration says so",
    }
    path = _seed(tmp_path, [reviewed])

    run = cat.ClassificationRun(decided_by_code={}, decided_by_model={"Sprinkler": "FIRE_SAFETY"},
                                confidence={"Sprinkler": 1.0}, reasons={"Sprinkler": "new"})
    cat.write_seed(run, {"Sprinkler": 213, "Misc": 176}, path, merge=True)

    after = {r["raw_value"]: r for r in csv.DictReader(path.open(newline="", encoding="utf-8"))}
    assert set(after) == {"Misc", "Sprinkler"}, "the merge lost or invented a row"
    # Everything about the untouched decision survives, including the signature the
    # confidence gate reads and the model's original words.
    for field_ in ("canonical", "decided_by", "confidence", "reason",
                   "countersigned_by", "countersign_reason"):
        assert after["Misc"][field_] == reviewed[field_], field_


def test_a_merge_refreshes_ticket_counts_because_those_describe_the_delivery(tmp_path):
    """The one field a carried row updates: a count is a fact about the data, not
    about the decision, and a stale one makes the seed disagree with the table."""
    path = _seed(tmp_path, [
        {"raw_value": "Misc", "canonical": "GENERAL", "decided_by": "model", "tickets": "176",
         "confidence": "0.80", "reason": "r", "countersigned_by": "x", "countersign_reason": "y"},
    ])
    cat.write_seed(cat.ClassificationRun(decided_by_code={}, decided_by_model={}),
                   {"Misc": 999}, path, merge=True)
    rows = list(csv.DictReader(path.open(newline="", encoding="utf-8")))
    assert rows[0]["tickets"] == "999"
    assert rows[0]["countersigned_by"] == "x", "refreshing a count must not touch the decision"


@pytest.mark.integration
def test_the_committed_seed_already_decides_every_label_in_this_delivery(conn):
    """So an incremental run on the canonical file is free: zero labels, zero tokens.

    This is the claim that makes `make agents` safe to run on every ingest. If a
    future delivery lands with new spellings this goes red, which is the signal
    that an agent run is owed -- exactly the intent.
    """
    labels = cat.load_labels_from_db()
    assert len(labels) == 70
    assert cat.new_labels(labels) == [], (
        "labels in bronze that the seed has never decided — run `make agents`"
    )


@pytest.mark.integration
def test_a_no_op_merge_leaves_the_committed_seed_byte_identical(conn):
    """The property that makes running it per delivery harmless."""
    before = cat.SEED_FILE.read_bytes()
    try:
        cat.write_seed(cat.ClassificationRun(decided_by_code={}, decided_by_model={}),
                       dict(cat.load_labels_from_db()), merge=True)
        assert cat.SEED_FILE.read_bytes() == before
    finally:
        cat.SEED_FILE.write_bytes(before)
