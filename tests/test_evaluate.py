"""Tests for the eval harness.

Two of these carry the weight. `test_the_harness_catches_the_human_override` is
the one that makes the harness worth running at all: the golden set contains
exactly one row where the model was wrong and a human fixed it, so a harness that
reports 31 of 31 is measuring nothing and this pins it at 30. And
`test_a_reply_with_unknown_field_names_is_a_silent_zero_not_an_error` pins the
failure the coverage metric exists for — the first real run parsed cleanly, raised
nothing, and produced zero mappings.

No test here reaches the network: the replay tests arm a urlopen that fails on
contact, and everything else scores a hand-built Completion.
"""

from __future__ import annotations

import json

import pytest

from pipeline.agents import cassette as tapes
from pipeline.agents import categories as cat
from pipeline.agents import evaluate as ev
from pipeline.agents import llm, prompts


@pytest.fixture(autouse=True)
def _offline(monkeypatch):
    """No key, no ambient cassette, and a urlopen that fails on contact.

    The harness's headline claim is that it scores a prompt version in CI with
    neither. Asserting it once per test is cheaper than trusting it.
    """
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    monkeypatch.delenv(tapes.ENV_MODE, raising=False)
    monkeypatch.delenv(tapes.ENV_PATH, raising=False)

    def urlopen(req, timeout=None):
        raise AssertionError("the eval harness reached the network")

    monkeypatch.setattr(llm.urllib.request, "urlopen", urlopen)


@pytest.fixture(scope="module")
def golden():
    return ev.load_golden()


# --------------------------------------------------------------------------- #
# The golden set
# --------------------------------------------------------------------------- #


def test_the_golden_set_is_the_reviewed_seed(golden):
    """39 code / 30 model / 1 human. The last number is the one that matters:
    it is the evidence that a human read the model's output and changed it."""
    assert len(golden) == 70
    by_decider = {d: sum(r.decided_by == d for r in golden) for d in ("code", "model", "human")}
    assert by_decider == {"code": 39, "model": 30, "human": 1}


def test_the_golden_split_is_the_split_the_code_would_make(golden):
    """Ties the frozen fixture to the live rule. If someone teaches
    `deterministic_map` a word like 'extermin', the fixture stops describing the
    system and this fails — rather than the harness quietly scoring the model on
    labels it would never be sent."""
    for row in golden:
        decided_by_code = cat.deterministic_map(row.raw_value) is not None
        assert decided_by_code == (row.decided_by == "code"), row.raw_value


def test_the_model_is_asked_about_thirty_one_labels(golden):
    labels = ev.labels_for_the_model(golden)
    assert len(labels) == 31
    assert ("DELETE ME", 5) in labels, "the overridden row must still be scored"


def test_the_label_order_is_fixed(golden):
    """The cassette key is a hash of the rendered prompt, so an unstable order
    would turn every replay into a miss."""
    assert ev.labels_for_the_model(golden) == ev.labels_for_the_model(golden)
    counts = [n for _, n in ev.labels_for_the_model(golden)]
    assert counts == sorted(counts, reverse=True)


# --------------------------------------------------------------------------- #
# Building the request
# --------------------------------------------------------------------------- #


def test_the_harness_renders_the_prompt_the_agent_would_send(golden):
    """THE DRIFT GUARD. `render_prompt` exists only because `cat.build_prompt`
    hardcodes the v2 file and an ablation needs another one. If the two ever
    disagree, the harness is scoring a prompt the pipeline never sends."""
    labels = ev.labels_for_the_model(golden)
    baseline = prompts.load(ev.VARIANTS[ev.BASELINE])
    assert ev.render_prompt(baseline, labels) == cat.build_prompt(labels)


def test_the_baseline_schema_is_the_agents_own_schema():
    assert ev.schema_for(cat.CANONICAL) == cat._SCHEMA


def test_ablating_the_escape_hatches_narrows_the_enum_too():
    """Removing them from the prose while leaving them in the JSON schema would
    ablate half the mechanism and report the result as the whole."""
    variant = prompts.load(ev.VARIANTS["no_escape_hatches"])
    canonical = ev.canonical_for(variant)
    assert set(cat.CANONICAL) - set(canonical) == set(ev.ESCAPE_HATCHES)
    enum = ev.schema_for(canonical)["properties"]["mappings"]["items"]["properties"]["canonical"]
    assert "UNKNOWN" not in enum["enum"]


def test_the_model_is_pinned_by_the_prompt_not_the_environment(monkeypatch):
    """A stale OPENROUTER_MODEL in a shell would change the cassette key and turn
    every replay into a miss."""
    monkeypatch.setattr(llm, "DEFAULT_MODEL", "someone/else:free")
    baseline = prompts.load(ev.VARIANTS[ev.BASELINE])
    assert ev.model_for(baseline) == "google/gemma-4-26b-a4b-it:free"
    assert ev.model_for(baseline, "an/override") == "an/override"


# --------------------------------------------------------------------------- #
# The scorer
# --------------------------------------------------------------------------- #


def _completion(payload, *, prompt_tokens=100, completion_tokens=50, seconds=1.0) -> llm.Completion:
    text = payload if isinstance(payload, str) else json.dumps(payload)
    return llm.Completion(text, "fake/model", prompt_tokens, completion_tokens, seconds)


LABELS = [("Exterminator", 276), ("Sprinkler", 213), ("asdf", 4)]
TRUTH = {"Exterminator": "PEST", "Sprinkler": "FIRE_SAFETY", "asdf": "TEST"}


def _score(mappings, labels=LABELS, truth=TRUTH):
    return ev.score_reply(
        _completion({"mappings": mappings}), labels, truth, canonical=cat.CANONICAL
    )


def test_a_perfect_reply_scores_perfectly():
    score = _score([
        {"raw_value": "Exterminator", "canonical": "PEST", "confidence": 1.0, "reason": "x"},
        {"raw_value": "Sprinkler", "canonical": "FIRE_SAFETY", "confidence": 1.0, "reason": "x"},
        {"raw_value": "asdf", "canonical": "TEST", "confidence": 1.0, "reason": "x"},
    ])
    assert (score.accuracy, score.coverage, score.format_compliance) == (1.0, 1.0, 1.0)
    assert score.misses == []


def test_accuracy_counts_the_labels_asked_not_the_labels_answered():
    """A model that answers one label and skips the two hard ones must not
    report 100%."""
    score = _score([
        {"raw_value": "Exterminator", "canonical": "PEST", "confidence": 1.0, "reason": "x"},
    ])
    assert score.accuracy == pytest.approx(1 / 3)
    assert score.coverage == pytest.approx(1 / 3)
    assert score.unanswered == ["Sprinkler", "asdf"]


def test_a_wrong_answer_is_named_not_just_counted():
    score = _score([
        {"raw_value": "Sprinkler", "canonical": "PLUMBING", "confidence": 1.0, "reason": "x"},
    ])
    assert score.misses == [("Sprinkler", "PLUMBING", "FIRE_SAFETY")]


def test_format_compliance_is_the_share_that_needed_no_rescue():
    """`_KEY_ALIASES` turns a schema-ignoring reply into a working one, which is
    the right call and also hides the regression. This is the number that shows
    it: coverage stays at 100% while compliance falls to 0%."""
    score = _score([
        {"value": "Exterminator", "category": "PEST", "confidence": 1.0, "reason": "x"},
        {"value": "Sprinkler", "category": "FIRE_SAFETY", "confidence": 1.0, "reason": "x"},
        {"value": "asdf", "category": "TEST", "confidence": 1.0, "reason": "x"},
    ])
    assert score.format_compliance == 0.0
    assert score.rescued_keys == 3
    assert score.coverage == 1.0 and score.accuracy == 1.0


def test_a_reply_with_unknown_field_names_is_a_silent_zero_not_an_error():
    """WHAT COVERAGE EXISTS FOR. The first real run returned valid JSON, raised
    nothing, and produced 0 of 31 mappings because the field names were the
    model's own. Accuracy alone reports that as 0% with no cause; coverage plus
    `unreadable_keys` says the reply was never readable in the first place."""
    score = _score([
        {"term": "Exterminator", "bucket": "PEST"},
        {"term": "Sprinkler", "bucket": "FIRE_SAFETY"},
        {"term": "asdf", "bucket": "TEST"},
    ])
    assert score.coverage == 0.0
    assert score.entries == 3 and score.unreadable_keys == 3
    assert score.off_enum == [], "an unreadable key is not an enum violation"


def test_an_out_of_enum_answer_is_recorded_and_dropped():
    score = _score([
        {"raw_value": "Sprinkler", "canonical": "SPRINKLERS", "confidence": 1.0, "reason": "x"},
    ])
    assert score.off_enum == ["Sprinkler -> SPRINKLERS"]
    assert score.answered == 0 and score.coverage == 0.0


def test_a_label_we_did_not_ask_about_is_counted_and_ignored():
    score = _score([
        {"raw_value": "Exterminator", "canonical": "PEST", "confidence": 1.0, "reason": "x"},
        {"raw_value": "INVENTED", "canonical": "HVAC", "confidence": 1.0, "reason": "x"},
    ])
    assert score.unasked == 1 and score.answered == 1


def test_confidence_is_split_at_the_threshold_the_prompt_asks_for():
    """The prompt says 'set confidence below 0.9 so a human reviews it'. 0.9
    itself is therefore NOT a flag — two golden rows sit exactly there."""
    score = _score([
        {"raw_value": "Exterminator", "canonical": "PEST", "confidence": 0.5, "reason": "x"},
        {"raw_value": "Sprinkler", "canonical": "PLUMBING", "confidence": 0.9, "reason": "x"},
        {"raw_value": "asdf", "canonical": "TEST", "confidence": 1.0, "reason": "x"},
    ])
    assert score.low_confidence == (1, 1)
    assert score.high_confidence == (2, 1)


def test_a_reply_that_is_not_a_list_of_mappings_fails_loudly():
    with pytest.raises(ev.EvalError, match="not a list"):
        ev.score_reply(
            _completion({"mappings": {"Exterminator": "PEST"}}),
            LABELS, TRUTH, canonical=cat.CANONICAL,
        )


def test_cost_comes_through_untouched():
    score = ev.score_reply(
        _completion({"mappings": []}, prompt_tokens=921, completion_tokens=770, seconds=42.8),
        LABELS, TRUTH, canonical=cat.CANONICAL,
    )
    assert (score.prompt_tokens, score.completion_tokens, score.seconds) == (921, 770, 42.8)


# --------------------------------------------------------------------------- #
# End to end, against the committed cassette
# --------------------------------------------------------------------------- #


@pytest.fixture
def replay():
    return tapes.Cassette(tapes.REPLAY, ev.RECONSTRUCTED)


def test_the_harness_catches_the_human_override(golden, replay):
    """THE TEST THIS HARNESS EXISTS FOR.

    `agent_output/classification_run.json` says the model answered 31 of 31 and
    the seed holds 30 model rows plus 1 human one, so a human corrected exactly
    one answer. A harness scoring 31 of 31 against that seed is measuring
    nothing at all. This pins 30, and pins WHICH one — a headline number with no
    named miss is not evidence.
    """
    result = ev.evaluate_variant(ev.BASELINE, golden, cassette=replay)
    score = result.repeats[0]
    assert (score.asked, score.correct) == (31, 30)
    assert score.misses == [("DELETE ME", "UNKNOWN", "TEST")]


def test_the_recorded_run_covered_every_label_and_honoured_the_schema(golden, replay):
    score = ev.evaluate_variant(ev.BASELINE, golden, cassette=replay).repeats[0]
    assert score.coverage == 1.0
    assert score.format_compliance == 1.0
    assert score.off_enum == []


def test_the_confidence_instruction_did_not_flag_the_wrong_answer(golden, replay):
    """The calibration finding, pinned so a future prompt change has to move it
    deliberately: on the recorded run the four sub-0.9 answers were all correct
    and the single error came back above the threshold. So confidence sorted
    debatable from undebatable, not right from wrong.

    Read with the caveat the tape's header states: the overridden row's own
    confidence did not survive the override, and the seed's 1.00 is carried
    through — which is what puts the miss in the high bucket.
    """
    score = ev.evaluate_variant(ev.BASELINE, golden, cassette=replay).repeats[0]
    low_n, low_ok = score.low_confidence
    high_n, high_ok = score.high_confidence
    assert (low_n, low_ok) == (4, 4)
    assert (high_n, high_ok) == (27, 26)


def test_repeats_are_supported_and_a_replay_has_no_variance(golden, replay):
    """N repeats exist because a free-tier model is not deterministic. Replayed,
    they are identical by construction — the cassette key does not include an
    attempt number — so a zero stdev here is a property of the tape, not
    evidence that the model is stable. The harness prints that too."""
    result = ev.evaluate_variant(ev.BASELINE, golden, repeats=3, cassette=replay)
    assert len(result.repeats) == 3
    assert result.spread(lambda r: r.accuracy) == (pytest.approx(30 / 31), 0.0)


def test_an_unknown_variant_is_a_clear_error(golden, replay, capsys, tmp_path):
    with pytest.raises(ev.EvalError, match="unknown variant"):
        ev.evaluate_variant("v3", golden, cassette=replay)
    assert ev.main(["--variants", "v3", "--out", str(tmp_path / "eval.json")]) == 2
    assert "unknown variant" in capsys.readouterr().err


# --------------------------------------------------------------------------- #
# The reconstructed cassette, and its provenance
# --------------------------------------------------------------------------- #


def test_the_cassette_says_it_is_reconstructed(golden):
    """A reader who opens the tape must not be able to mistake it for a captured
    transcript. If a future re-record drops the header, this fails."""
    doc = json.loads(ev.RECONSTRUCTED.read_text())
    header = "\n".join(doc["_PROVENANCE"])
    assert "RECONSTRUCTED, NOT CAPTURED FROM THE WIRE" in header
    assert "seeds/category_map.csv" in header


def test_the_reconstruction_records_the_model_answer_not_the_human_correction(golden, tmp_path):
    """Recording the human's fix would give the harness nothing to catch."""
    path = ev.reconstruct_cassette(golden, path=tmp_path / "tape.json")
    entry = next(iter(json.loads(path.read_text())["interactions"].values()))
    mappings = json.loads(entry["response"]["text"])["mappings"]
    by_value = {m["raw_value"]: m["canonical"] for m in mappings}
    assert by_value["DELETE ME"] == "UNKNOWN"
    assert {r.raw_value for r in golden if r.decided_by == "human"} == {"DELETE ME"}


def test_the_reconstruction_is_reproducible(golden, tmp_path):
    """The committed tape is not a hand-edited artefact: this rebuilds it."""
    rebuilt = ev.reconstruct_cassette(golden, path=tmp_path / "tape.json")
    assert json.loads(rebuilt.read_text()) == json.loads(ev.RECONSTRUCTED.read_text())


def test_an_override_that_does_not_say_what_the_model_said_cannot_be_reconstructed(
    golden, tmp_path
):
    """The audit note in the seed's reason column is load-bearing, not prose. If
    a future override omits it, the model's original answer is gone and the
    harness must say so rather than invent one."""
    stripped = [
        r if r.decided_by != "human" else ev.GoldenRow(
            r.raw_value, r.canonical, r.decided_by, r.tickets, r.confidence, "fixed by hand"
        )
        for r in golden
    ]
    with pytest.raises(ev.EvalError, match="cannot be recovered"):
        ev.reconstruct_cassette(stripped, path=tmp_path / "tape.json")


def test_replay_is_keyed_on_the_exact_prompt(golden, replay):
    """A prompt edit must be a loud miss, not a stale score attributed to the new
    wording. This is what stops the harness reporting v3's number for v2's run."""
    labels = ev.labels_for_the_model(golden)
    baseline = prompts.load(ev.VARIANTS[ev.BASELINE])
    with pytest.raises(tapes.CassetteMiss):
        llm.complete(
            ev.render_prompt(baseline, labels) + "\nOne more thing.",
            system=baseline.system,
            model=ev.model_for(baseline),
            cassette=replay,
        )


# --------------------------------------------------------------------------- #
# The ablation variants
# --------------------------------------------------------------------------- #


def _words(text: str) -> str:
    """Wording only. Rewrapping a paragraph is not an ablation."""
    return " ".join(text.split())


CONFIDENCE_SENTENCE = (
    "For anything where a reasonable person could disagree, set confidence "
    "below 0.9 so a human reviews it."
)
HATCH_SENTENCE = (
    "If a value is not a category at all, say so using the escape hatches "
    "rather than guessing a plausible one."
)


def test_the_confidence_ablation_is_v2_minus_exactly_one_sentence():
    """An ablation that also changes something else measures the wrong thing, and
    a difference in score could no longer be attributed to the element removed."""
    base = _words(prompts.load(ev.VARIANTS[ev.BASELINE]).user_template)
    variant = _words(prompts.load(ev.VARIANTS["no_confidence"]).user_template)
    assert CONFIDENCE_SENTENCE in base
    assert variant == _words(base.replace(CONFIDENCE_SENTENCE, ""))


def test_the_escape_hatch_ablation_is_v2_minus_exactly_one_block():
    baseline = prompts.load(ev.VARIANTS[ev.BASELINE])
    variant = prompts.load(ev.VARIANTS["no_escape_hatches"])

    head, _, tail = baseline.user_template.partition("ESCAPE HATCHES")
    _, marker, rest = tail.partition("VALUES TO MAP")
    assert marker, "the v2 prompt no longer has the block this ablation removes"
    assert _words(variant.user_template) == _words(head + marker + rest)

    # The system half points at the hatches too; leaving that sentence in would
    # ablate the list while keeping the instruction to use it.
    assert HATCH_SENTENCE in _words(baseline.system)
    assert _words(variant.system) == _words(_words(baseline.system).replace(HATCH_SENTENCE, ""))


def test_the_escape_hatch_ablation_removes_the_hatches_and_nothing_else():
    variant = prompts.load(ev.VARIANTS["no_escape_hatches"])
    for hatch in ev.ESCAPE_HATCHES:
        assert hatch not in variant.user_template
        assert hatch not in variant.system
    for canonical in set(cat.CANONICAL) - set(ev.ESCAPE_HATCHES):
        assert canonical in variant.user_template
    assert "set confidence below 0.9" in variant.user_template


def test_the_confidence_ablation_removes_the_instruction_and_nothing_else():
    variant = prompts.load(ev.VARIANTS["no_confidence"])
    assert "confidence" not in variant.user_template
    for canonical in cat.CANONICAL:
        assert canonical in variant.user_template, canonical


def test_the_confidence_ablation_still_requires_a_confidence_number():
    """Dropping the field from the schema too would make the variant unscoreable
    on the one metric it exists to test."""
    variant = prompts.load(ev.VARIANTS["no_confidence"])
    schema = ev.schema_for(ev.canonical_for(variant))
    item = schema["properties"]["mappings"]["items"]
    assert "confidence" in item["required"]


def test_ablation_prose_is_not_sent_to_the_model():
    """Each variant explains itself at the top of the file. That explanation must
    not reach the model — it names the thing being ablated."""
    for name in ("no_escape_hatches", "no_confidence"):
        variant = prompts.load(ev.VARIANTS[name])
        for marker in ("ABLATION VARIANT", "load-bearing", "What to look for"):
            assert marker not in variant.user_template
            assert marker not in variant.system


# --------------------------------------------------------------------------- #
# The CLI — what `make eval` and CI actually run
# --------------------------------------------------------------------------- #


def test_the_offline_run_is_green_with_no_key_and_no_network(tmp_path, capsys):
    out = tmp_path / "eval.json"
    assert ev.main(["--out", str(out)]) == 0
    report = json.loads(out.read_text())
    assert report["variants"][0]["accuracy_mean"] == pytest.approx(30 / 31, abs=1e-4)


def test_every_run_prints_the_circularity_caveat(tmp_path, capsys):
    """Non-negotiable. The number is only honest with the caveat attached, so the
    caveat ships with the number rather than living in a docstring."""
    ev.main(["--out", str(tmp_path / "eval.json")])
    printed = capsys.readouterr().out
    assert "REGRESSION HARNESS, NOT AN ACCURACY BENCHMARK" in printed
    assert "reproduces what we approved" in printed
    assert "RECONSTRUCTED" in printed.upper()


def test_the_report_carries_the_caveat_too(tmp_path):
    """A JSON file outlives the terminal it was printed in."""
    out = tmp_path / "eval.json"
    ev.main(["--out", str(out)])
    report = json.loads(out.read_text())
    assert "regression" in report["harness"]
    assert "not correctness" in report["caveat"]


def test_an_unrecorded_ablation_is_reported_as_unrun_not_as_zero(tmp_path, capsys):
    """Nobody has paid for those replies yet. Reporting 0% would be a claim about
    the prompt rather than about the tape."""
    out = tmp_path / "eval.json"
    assert ev.main(["--variants", "no_escape_hatches", "--out", str(out)]) == 1
    printed = capsys.readouterr().out
    assert "NOT SCORED" in printed and "OPENROUTER_API_KEY" in printed
    variant = json.loads(out.read_text())["variants"][0]
    assert "accuracy_mean" not in variant and "error" in variant


def test_a_live_run_without_a_key_says_so_rather_than_scoring_zero(tmp_path, capsys):
    out = tmp_path / "eval.json"
    assert ev.main(["--live", "--cassette", str(tmp_path / "t.json"), "--out", str(out)]) == 1
    assert "OPENROUTER_API_KEY" in capsys.readouterr().out


def test_the_cli_never_consults_an_ambient_cassette(tmp_path, monkeypatch):
    """A stale LLM_CASSETTE in a shell must not decide whether this run replays a
    tape or spends money. The mode is always passed explicitly."""
    monkeypatch.setenv(tapes.ENV_MODE, tapes.RECORD)
    monkeypatch.setenv(tapes.ENV_PATH, str(tmp_path / "ambient.json"))
    assert ev.main(["--out", str(tmp_path / "eval.json")]) == 0
    assert not (tmp_path / "ambient.json").exists()
