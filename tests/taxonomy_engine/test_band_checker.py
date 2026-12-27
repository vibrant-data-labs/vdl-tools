"""The band checker: what it is sent, and where each answer comes from (no calls, no database)."""

import json
from contextlib import nullcontext
from dataclasses import replace

import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine import band_checker


@pytest.fixture
def scores(make_scores):
    """In the band (0.2 up to 0.85): a's Trees and Crops, b's Solar. The other scores are outside it."""
    return make_scores({"a#d0": {"t000": 0.5, "t005": 0.84, "t004": 0.2, "t006": 0.19},
                        "b#description": {"t006": 0.3, "t004": 0.85}})


def response(answers, missing="nothing"):
    """What the checker sends back for {entry id: answer}."""
    entries = [{"entry_id": entry, "missing": missing, "answer": answer, "difficult": False, "reason": f"{entry} read"}
               for entry, answer in answers.items()]
    return json.dumps({"entries": entries, "text_quality": "specific", "better_id": "", "missing_entry": ""})


@pytest.fixture
def check(monkeypatch, fake_cache, units, scores, taxonomy, settings, tmp_path):
    """Run the checker with a cache that holds ``{text id: response}`` for today's requests."""
    nodes, deepest = taxonomy

    def run_check(stored, settings=settings, previous=None):
        listed = band_checker.listed_entries(scores, nodes, settings)
        requests = band_checker.build_requests(units, listed, nodes, deepest, settings)
        cache = fake_cache({"C::" + unit: (requests[unit], answer) for unit, answer in stored.items()})
        monkeypatch.setattr(band_checker, "open_session", nullcontext)
        monkeypatch.setattr(band_checker, "checker_cache", lambda *args: cache)
        return band_checker.run_checker(units, scores, nodes, deepest, settings, tmp_path, previous=previous)

    return run_check


BOTH = {"a#d0": response({"t004": "yes", "t005": "no"}), "b#description": response({"t006": "yes"})}


def test_only_checked_entries_inside_the_band_are_listed(scores, taxonomy, settings):
    listed = band_checker.listed_entries(scores, taxonomy[0], settings)
    assert listed[["activity_id", "node_id"]].values.tolist() == [["a#d0", "t004"], ["a#d0", "t005"],
                                                                  ["b#description", "t006"]]


def test_request_text(units, scores, taxonomy, settings):
    nodes, deepest = taxonomy
    listed = band_checker.listed_entries(scores, nodes, settings)
    request = band_checker.build_requests(units, listed, nodes, deepest, settings)["a#d0"]
    assert request == ("Line of work:\nPlants oaks\n\nEntries to answer about:\n\n"
                       "[t004] Land > Growing > Trees\nDefinition: Planting trees\n\n"
                       "[t005] Land > Growing > Crops\nDefinition: Growing crops")
    # with the children as examples, only entries that have children change
    examples = replace(settings, children_in_question={**settings.children_in_question, "checker": "examples"},
                       children_may_differ=True)
    request = band_checker.build_requests(units, listed, nodes, deepest, examples)["a#d0"]
    assert "Definition: Planting trees Examples of the work it covers: Oak; Pine.\n\n" in request
    assert request.endswith("Definition: Growing crops")


def test_instructions_end_with_every_entry_name(taxonomy, settings):
    assert band_checker.full_instructions(taxonomy[0], settings) == (
        "Check each entry.\n\nLand > Growing\n- [t004] Trees\n- [t005] Crops\n\nEnergy > Power\n- [t006] Solar\n")


def test_answers_from_the_cache(check):
    result = check(BOTH)
    assert result["checks"][["node_id", "answer", "answered"]].values.tolist() == [
        ["t004", "yes", True], ["t005", "no", True], ["t006", "yes", True]]
    assert result["counts"] == {"stored files": 0, "cache": 2, "new calls": 0, "not answered": 0}


def test_skipped_and_unlisted_entries(check):
    # the checker skipped t005, answered about t001 (not listed), and sent nothing about b
    result = check({"a#d0": response({"t004": "yes", "t001": "yes"}), "b#description": ""})
    assert result["checks"][["node_id", "answer", "answered"]].values.tolist() == [
        ["t004", "yes", True], ["t005", "no", False], ["t006", "no", False]]


def test_no_calls_without_run(check, capsys):
    assert check({"a#d0": BOTH["a#d0"]}) is None
    assert "C::b#description" in capsys.readouterr().out


def test_stored_answers_come_first(check, settings):
    previous = check(BOTH)
    # the cache now says no to everything, as after a test that used the same request ids
    replaced = {"a#d0": response({"t004": "no", "t005": "no"}), "b#description": response({"t006": "no"})}
    result = check(replaced, previous=previous)
    assert result["counts"]["stored files"] == 2
    assert result["checks"].equals(previous["checks"])

    # other instructions, another model option or another request: the stored answers don't count
    changed = [replace(settings, checker_instructions="Check again.\n\n"), replace(settings, checker_effort="high")]
    for variant in changed:
        assert check(replaced, settings=variant, previous=previous)["counts"]["stored files"] == 0
    other_request = {**previous, "requests": {**previous["requests"], "a#d0": band_checker.fingerprint("other")}}
    result = check(replaced, previous=other_request)
    assert result["counts"] == {"stored files": 1, "cache": 1, "new calls": 0, "not answered": 0}
    assert result["checks"]["answer"].tolist() == ["no", "no", "yes"]


def test_quote_prices_the_instructions_once_in_full():
    price = {"input": 0, "output": 0, "cache_read": 1.0, "cache_write": 10.0}
    listed = band_checker.pd.DataFrame({"activity_id": ["a", "b"], "node_id": ["t1", "t1"]})
    dollars = band_checker.quoted_dollars({"a": "x" * 30, "b": "x" * 30}, listed, "y" * 300, price)
    # 100 tokens of instructions and 10 of request: written, written; then read, written
    assert dollars == pytest.approx({"a": 1100e-6, "b": 200e-6})
