"""An update run from start to finish: what it reuses, when it stops, and its record (no calls, no database)."""

import json
from contextlib import nullcontext
from dataclasses import replace
from types import SimpleNamespace

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine import band_checker, jev_scoring, run_mapping, run_record
from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import build_inputs
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports import inputs_report
from vdl_tools.shared_tools.taxonomy_mapping.engine.taxonomy import (
    add_question_text,
    build_question_sets,
    load_deepest,
    load_nodes,
)

FIELDS = ["what_happens", "subject", "aim", "methods", "who_carries_it_out", "who_it_serves", "geography"]
# Jev's score per entry: Trees is inside the band, Solar above it
SCORES = {"Plants oaks": {"t000": 0.75, "t002": 0.72, "t004": 0.5, "td0000": 0.9},
          "Sells solar": {"t001": 0.9, "t003": 0.9, "t006": 0.9, "td0002": 0.85}}


class AnsweringCache:
    """Has an answer to every request, except those whose id is in ``absent``."""

    def __init__(self, answer, absent):
        self.answer, self.absent = answer, absent

    def get_prompt_response_obj_bulk(self, given_ids_texts, request_kwargs=None):
        rows, missing = [], {}
        for given_id, text in given_ids_texts:
            if given_id in self.absent:
                missing[(given_id, text)] = 3       # failed as often as allowed
                continue
            row = {"given_id": given_id, "input_text": text, "response_text": self.answer(text),
                   "response_full": {"usage": {}}, "date_added": None, "date_updated": None}
            rows.append(SimpleNamespace(**row, to_dict=row.copy))
        return rows, missing


def jev_answer(questions, text):
    scores = next(scores for activity, scores in SCORES.items() if activity in text)
    return json.dumps({question: {"noul": scores.get(question, 0.05)} for question in questions})


CHECKER_YES = json.dumps({"entries": [{"entry_id": "t004", "missing": "nothing", "answer": "yes", "difficult": False,
                                       "reason": "It plants trees"}],
                          "text_quality": "specific", "better_id": "", "missing_entry": ""})


def organizations(activities):
    """The pool and the extraction for {uid: activity}, one line of work each."""
    uids = list(activities)
    pool = pd.DataFrame({"uid": uids, "Organization": uids, "Org Type": "x", "Description": "", "Funding": 100.0,
                         "Website": "site"})
    ext_orgs = pd.DataFrame({"uid": uids, "text_source": "website", "site_matches_organization": "yes",
                             "site_match_evidence": ""})
    lines = pd.DataFrame([{"activity_id": "x", "uid": uid, "name": uid, "text_source": "website", "activity_index": 0,
                           "activity": activity, "evidence": f"We do: {activity}", "prominence": "core",
                           "specificity": "specific",
                           **dict.fromkeys(FIELDS, "not stated")}
                          for uid, activity in activities.items()])
    texts_sent = pd.DataFrame({"uid": uids, "source": "website", "Website": "site"})
    return pool, (ext_orgs, lines, texts_sent)


@pytest.fixture
def workbook(sheets, write_workbook):
    return write_workbook(sheets)


@pytest.fixture
def earlier(tmp_path, settings, workbook):
    """The folder of an earlier run of organization "a", with its record added."""
    folder = tmp_path / "earlier"
    folder.mkdir()
    pool, extraction = organizations({"a": "Plants oaks"})
    orgs, units = build_inputs(pool, *extraction)
    nodes = load_nodes(workbook, settings)
    deepest = load_deepest(workbook, nodes, settings)
    scores = pd.DataFrame({"activity_id": "a#d0", "node_id": nodes["node_id"],
                           "prob": [SCORES["Plants oaks"].get(node, 0.05) for node in nodes["node_id"]]})
    checks = band_checker.listed_entries(scores, nodes, settings).assign(
        missing="nothing", answer="yes", difficult=False, reason="It plants trees", text_quality="specific",
        better_id="", missing_entry="", answered=True)
    deep = deepest[deepest["Solution"] == "Trees"].drop(columns=["Definition", "question"])
    deep = deep.assign(activity_id="a#d0", prob=[0.9, 0.05])
    # the scores in two files, as One Earth's December run has them
    scores.head(3).to_parquet(folder / "part_0.parquet")
    scores.tail(4).to_parquet(folder / "part_1.parquet")
    for name, table in {"nodes": nodes, "details": deepest, "orgs": orgs, "units": units, "checks": checks,
                        "deep": deep}.items():
        table.to_parquet(folder / f"{name}.parquet")
    return folder


FILES = {"nodes": "nodes.parquet", "deepest_entries": "details.parquet", "orgs": "orgs.parquet",
         "units": "units.parquet", "scores": "part_*.parquet", "checks": "checks.parquet",
         "deepest_scores": "deep.parquet"}


@pytest.fixture
def add_record(earlier, settings, workbook):
    def add(settings=settings):
        nodes = load_nodes(workbook, settings)
        questions = build_question_sets(add_question_text(nodes, settings), settings)
        return run_record.record_earlier_run(earlier, FILES, questions, workbook, settings, "earlier", "2026-12-16",
                                             "extraction 1", {"test": {"labels_folder": "labels", "measured_on": "earlier"}})

    return add


@pytest.fixture
def update(monkeypatch, tmp_path, settings, workbook, earlier, add_record):
    """Run an update after ``earlier``, for {uid: activity}; ``absent`` request ids have no answer."""
    add_record()
    topics_asked = []

    def run(activities, absent=(), settings=settings, folder="new", read=None, **kwargs):
        pool, extraction = organizations(activities)
        monkeypatch.setattr(run_mapping, "read_extraction", read or (lambda uri: extraction))
        for module in (jev_scoring, band_checker):
            monkeypatch.setattr(module, "open_session", nullcontext)
        monkeypatch.setattr(jev_scoring, "jev_cache", lambda session, questions, name: AnsweringCache(
            lambda text: jev_answer(questions, text), absent))
        monkeypatch.setattr(band_checker, "checker_cache",
                            lambda *args: AnsweringCache(lambda text: CHECKER_YES, absent))
        monkeypatch.setattr(run_mapping, "make_topics", lambda *args: topics_asked.append(args) or True)
        return run_mapping.run_mapping(pool, "extraction 2", workbook, settings, tmp_path / folder, earlier, **kwargs)

    run.topics_asked = topics_asked
    return run


def test_report_1_can_be_built_before_the_mapping(update, tmp_path, settings, monkeypatch):
    # stop where Jev's full pass would wait for approval
    monkeypatch.setattr(run_mapping, "full_pass", lambda *args: None)
    assert update({"a": "Plants oaks", "b": "Sells solar"}) is None
    assert not (tmp_path / "new/run.json").exists()
    text = inputs_report.build_report(tmp_path / "new", tmp_path / "pages", settings, {}).read_text()
    assert "Based on 2 organizations and 2 texts" in text


def test_an_update_ends_with_the_topics(update, tmp_path, settings):
    update({"a": "Plants oaks"})
    # no cap: make_topics itself runs only if it is small, and a larger quote doesn't stop the finished run
    update({"a": "Plants oaks"}, folder="unapproved", run=True)
    update({"a": "Plants oaks"}, folder="approved", run=True, caps_usd={"subject_topics": 2})
    assert update.topics_asked == [(tmp_path / "new", settings, None, False), (tmp_path / "unapproved", settings, None, False),
                                   (tmp_path / "approved", settings, 2, True)]


def test_a_new_organization_joins_the_earlier_ones(update, tmp_path, earlier):
    tables = update({"a": "Plants oaks", "b": "Sells solar"})
    assert tables["funding"].groupby("id")["FundingFrac"].sum().to_dict() == {"a": 1.0, "b": 1.0}
    record = json.loads((tmp_path / "new/run.json").read_text())
    assert record["previous_run"] == str(earlier.resolve())
    assert (record["organizations"], record["organizations_not_in_previous_run"]) == (2, 1)
    assert record["steps"]["full_pass"]["answers_from"] == {"stored files": 1, "cache": 1, "new calls": 0,
                                                            "not answered": 0}
    # b has nothing in the band, so the checker had only a's request, which was stored
    assert record["steps"]["checker"]["answers_from"]["stored files"] == 1
    assert record["label_runs"] == {"test": {"labels_folder": "labels", "measured_on": "earlier"}}
    assert (tmp_path / "new/export/funding.parquet").exists()


def test_the_next_run_can_start_from_this_one(update, tmp_path, settings, workbook, monkeypatch):
    first = update({"a": "Plants oaks", "b": "Sells solar"})
    pool, extraction = organizations({"a": "Plants oaks", "b": "Sells solar"})
    # a folder of the same name, because the evidence shows the run's name
    second = run_mapping.run_mapping(pool, "extraction 2", workbook, settings, tmp_path / "later/new", tmp_path / "new")
    assert all(first[name].equals(second[name]) for name in first)
    steps = json.loads((tmp_path / "later/new/run.json").read_text())["steps"]
    assert all(step["answers_from"]["cache"] == 0 for step in steps.values())


def test_deep_pass_under_matched_parents_only(tmp_path, earlier, add_record, update, settings):
    (earlier / "run.json").unlink()
    (earlier / "question_sets.json").unlink()
    (earlier / "checker_requests.parquet").unlink()
    matched_only = replace(settings, deep_pass_from=None)
    add_record(matched_only)
    tables = update({"a": "Plants oaks", "b": "Sells solar"}, settings=matched_only)
    # Trees matched on the checker's yes, Solar on Jev's score
    assert set(tables["paths"]["Detail"].dropna()) == {"Oak", "Rooftop"}


def test_a_changed_method_stops_an_update(update, settings):
    with pytest.raises(ValueError, match=r"check_band: \[0.2, 0.85\] before, \[0.2, 0.9\] now"):
        update({"a": "Plants oaks"}, settings=replace(settings, check_band=(0.2, 0.9)))
    with pytest.raises(ValueError, match="checker_fingerprint"):
        update({"a": "Plants oaks"}, settings=replace(settings, checker_instructions="Other rules"))


def test_a_text_without_scores_stops_the_run(update, tmp_path):
    with pytest.raises(RuntimeError, match="have no scores"):
        update({"a": "Plants oaks", "b": "Sells solar"}, absent={"b#d0"})
    assert not (tmp_path / "new/run.json").exists()


def test_new_organizations_are_extracted_once(update, tmp_path, monkeypatch, earlier):
    activities = {"a": "Plants oaks", "b": "Sells solar"}
    asked = []

    def extract(new_orgs, uri, extraction, folder, cap, run, *sources):
        asked.append((new_orgs["uid"].tolist(), uri, cap))
        if not run:
            return None
        (folder / "extraction").mkdir(parents=True)
        (folder / "extraction/run.json").write_text(json.dumps({"answers_from": {"not answered": 0}}))
        return {}

    monkeypatch.setattr(run_mapping, "extract_new_organizations", extract)
    # before the extraction, only a's lines of work are there; the run's own folder has both
    only_a, both = (organizations(part)[1] for part in ({"a": "Plants oaks"}, activities))

    def read(uri):
        return both if uri.endswith("new/extraction") else only_a

    assert update(activities, read=read) is None                       # quoted only
    assert update(activities, read=read, run=True, caps_usd={"extraction": 5}) is not None
    assert asked == [(["b"], "extraction 2", None), (["b"], "extraction 2", 5)]
    record = json.loads((tmp_path / "new/run.json").read_text())
    assert record["extraction"] == str((tmp_path / "new/extraction").resolve())
    assert record["calls_failed"]["extraction"] == 0
    # a second try in the same folder reads what was saved
    (tmp_path / "new/run.json").unlink()
    assert update(activities, read=read) is not None
    assert len(asked) == 2


def test_an_extraction_that_lost_organizations_stops_the_run(update):
    with pytest.raises(ValueError, match="1 organizations had lines of work"):
        update({"a": "Plants oaks"}, read=lambda uri: organizations({"b": "Sells solar"})[1])


def test_folders_run_kinds_and_caps_are_checked(update, earlier):
    with pytest.raises(FileExistsError):
        update({"a": "Plants oaks"}, folder=earlier.name)
    with pytest.raises(NotImplementedError, match="improve"):
        update({"a": "Plants oaks"}, run_kind="improve")
    with pytest.raises(ValueError, match="full pass"):
        update({"a": "Plants oaks"}, caps_usd={"full pass": 5})


def test_failed_requests_are_retried_before_the_run_goes_on():
    not_answered = pd.DataFrame({"group": [0, 0], "given_id": ["x", "y"], "n_errors": [1, 3]})
    with pytest.raises(RuntimeError, match="1 requests failed"):
        run_mapping.stop_if_unfinished("checker", not_answered)
    run_mapping.stop_if_unfinished("checker", not_answered.tail(1))     # given up on: goes on


def test_a_record_needs_the_settings_the_run_was_made_with(add_record, settings, earlier):
    with pytest.raises(ValueError, match="the checker read"):
        add_record(replace(settings, check_band=(0.2, 0.4)))
    assert not (earlier / "run.json").exists()
    add_record()
    with pytest.raises(FileExistsError):
        add_record()
