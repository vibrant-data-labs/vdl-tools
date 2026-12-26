"""Jev's full pass and deep pass: where each score comes from (no calls, no database)."""

import json
from contextlib import nullcontext
from dataclasses import replace

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine import jev_scoring
from vdl_tools.shared_tools.taxonomy_mapping.engine.taxonomy import add_question_text, build_question_sets


@pytest.fixture
def jev(monkeypatch, fake_cache):
    """Fill the cache with ``jev({text id: (text, {question id: score})})``. Each question set sees its own part."""
    stored = {}

    def make_cache(session, questions, prompt_name):
        answers = {}
        for unit_id, (text, scores) in stored.items():
            if set(questions) <= set(scores):
                answers[unit_id] = (text, json.dumps({q: {"noul": scores[q]} for q in questions}))
        return fake_cache(answers)

    monkeypatch.setattr(jev_scoring, "open_session", nullcontext)
    monkeypatch.setattr(jev_scoring, "jev_cache", make_cache)
    return stored.update


@pytest.fixture
def question_sets(settings, taxonomy):
    return build_question_sets(add_question_text(taxonomy[0], settings), settings)


def all_scores(question_sets, prob):
    return {node_id: prob for questions in question_sets.values() for node_id in questions}


def test_full_pass_reads_the_cache(jev, units, question_sets, settings, tmp_path):
    jev({"a#d0": ("Plants oaks", all_scores(question_sets, 0.4)),
         "b#description": ("Sells solar", all_scores(question_sets, 0.6))})
    result = jev_scoring.full_pass(units, question_sets, settings, tmp_path)
    assert result["counts"] == {"stored files": 0, "cache": 2, "new calls": 0, "not answered": 0}
    assert result["scores"].groupby("activity_id")["prob"].agg(["size", "max"]).values.tolist() == [[7, 0.4], [7, 0.6]]


def test_full_pass_makes_no_calls_without_run(jev, units, question_sets, settings, tmp_path, capsys):
    jev({"a#d0": ("Plants oaks", all_scores(question_sets, 0.4))})
    assert jev_scoring.full_pass(units, question_sets, settings, tmp_path) is None
    assert "b#description" in capsys.readouterr().out       # what is missing is listed


def test_run_without_an_approved_cap_stops(jev, units, question_sets, settings, tmp_path):
    with pytest.raises(ValueError, match="no approved cap"):
        jev_scoring.full_pass(units, question_sets, settings, tmp_path, run=True)


def test_stored_scores_come_first_and_only_for_unchanged_texts(jev, units, question_sets, settings, tmp_path,
                                                               make_scores):
    jev({"b#description": ("Sells solar", all_scores(question_sets, 0.6)),
         "a#d0": ("Plants oaks", all_scores(question_sets, 0.4))})
    previous = {"units": units.assign(state=["Plants oaks", "Sold wind"]), "question_sets": question_sets,
                "scores": make_scores({unit: all_scores(question_sets, 0.1) for unit in units["activity_id"]})}
    result = jev_scoring.full_pass(units, question_sets, settings, tmp_path, previous=previous)
    # a's text is the same, so its stored 0.1 is kept; b's changed, so its score comes from the cache
    assert result["scores"].groupby("activity_id")["prob"].max().to_dict() == {"a#d0": 0.1, "b#description": 0.6}
    assert result["counts"]["stored files"] == 1

    # a text whose stored scores are incomplete is asked again
    previous["scores"] = previous["scores"].iloc[1:]
    result = jev_scoring.full_pass(units, question_sets, settings, tmp_path, previous=previous)
    assert result["counts"]["stored files"] == 0
    assert len(result["scores"]) == 14


def test_changed_questions_are_asked_again(jev, units, question_sets, settings, tmp_path, make_scores):
    jev({unit: (text, all_scores(question_sets, 0.4)) for unit, text in zip(units["activity_id"], units["state"])})
    old_questions = {"all": {**question_sets["all"], "t000": {"type": "noul", "instructions": "Older wording"}}}
    previous = {"units": units, "question_sets": old_questions,
                "scores": make_scores({unit: all_scores(question_sets, 0.1) for unit in units["activity_id"]})}
    result = jev_scoring.full_pass(units, question_sets, settings, tmp_path, previous=previous)
    assert result["counts"]["stored files"] == 0
    assert set(result["scores"]["prob"]) == {0.4}


def test_deep_pass_parents(settings, taxonomy, make_scores):
    nodes, deepest = taxonomy
    # t000 is a sector, t005 (Crops) has no details, t006 is just below the cutoff
    scores = make_scores({"a#d0": {"t000": 0.9, "t004": 0.1, "t005": 0.9, "t006": 0.09}})
    parents = jev_scoring.deep_pass_parents(scores, nodes, deepest, settings)
    assert parents.values.tolist() == [["a#d0", "t004"]]

    matched_only = replace(settings, deep_pass_from=None)
    with pytest.raises(ValueError, match="matched"):
        jev_scoring.deep_pass_parents(scores, nodes, deepest, matched_only)
    matched = pd.DataFrame({"activity_id": ["a#d0", "a#d0"], "node_id": ["t001", "t006"]})
    parents = jev_scoring.deep_pass_parents(scores, nodes, deepest, matched_only, matched)
    assert parents.values.tolist() == [["a#d0", "t006"]]


def test_deep_pass_mixes_stored_and_cached_scores(jev, units, settings, taxonomy, tmp_path):
    nodes, deepest = taxonomy
    parents = pd.DataFrame({"activity_id": ["a#d0", "b#description", "b#description"],
                            "node_id": ["t004", "t004", "t006"]})
    jev({"a#d0": ("Plants oaks", {"td0000": 0.5, "td0001": 0.5}),
         "b#description": ("Sells solar", {"td0000": 0.5, "td0001": 0.5, "td0002": 0.5})})
    # stored: all of a's scores under Trees, but only one of b's two
    previous = {"units": units, "question_sets": jev_scoring.deep_question_sets(nodes, deepest, settings),
                "scores": pd.DataFrame({"activity_id": ["a#d0", "a#d0", "b#description"],
                                        "detail_id": ["td0000", "td0001", "td0000"], "prob": [0.9, 0.8, 0.7]})}
    result = jev_scoring.deep_pass(units, parents, nodes, deepest, settings, tmp_path, previous=previous)
    assert result["counts"] == {"stored files": 1, "cache": 2, "new calls": 0, "not answered": 0}
    scores = result["scores"].set_index(["activity_id", "Detail"])["prob"].to_dict()
    assert scores == {("a#d0", "Oak"): 0.9, ("a#d0", "Pine"): 0.8, ("b#description", "Oak"): 0.5,
                      ("b#description", "Pine"): 0.5, ("b#description", "Rooftop"): 0.5}


def test_an_answer_without_every_score_stops():
    answers = {"a#d0": {"response_text": json.dumps({"q1": {"noul": 0.5}})}}
    with pytest.raises(ValueError, match="q2"):
        jev_scoring.answers_to_scores(answers, {"q1": {}, "q2": {}}, "node_id")
