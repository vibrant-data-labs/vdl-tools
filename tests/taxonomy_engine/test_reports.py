"""The report pages, from a small made-up run (no calls, no database)."""

import json
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine.band_checker import listed_entries
from vdl_tools.shared_tools.taxonomy_mapping.engine.export import build_export, write_export
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports import (
    improvement_headline,
    improvement_report,
    inputs_report,
    progress_page,
    quality_report,
    stopped_work,
    subject_topics,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.comparison import compare_with_previous, load_run
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import load_test_sample
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import verdict
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.text_sources import match_rate_section

# Each kind of organization has one line of work. Jev's scores (0.05 elsewhere), and the checker's answers in the band.
KINDS = {
    "trees": ({"t000": 0.9, "t002": 0.9, "t004": 0.5}, {"t004": "yes"}),                  # reaches Trees
    "solar": ({"t001": 0.9, "t003": 0.9, "t006": 0.9}, {}),                               # reaches Solar, never checked
    "vague": ({"t000": 0.9, "t002": 0.9, "t004": 0.3}, {"t004": "partly_general"}),       # stops at Growing
    "bees": ({"t000": 0.9, "t002": 0.9}, {}),                                             # stops at Growing, a gap
    "nothing": ({}, {}),
}


@pytest.fixture
def make_run(tmp_path, settings, taxonomy):
    """Write a finished run with these organizations, {uid: kind}, and return its folder."""
    nodes, deepest = taxonomy

    def make(name, kinds, previous=None):
        folder = tmp_path / name
        folder.mkdir()
        uids = list(kinds)
        orgs = pd.DataFrame({
            "uid": uids, "Organization": [f"Org {uid}" for uid in uids], "Org Type": "x", "Description": "",
            "Funding": 1e6, "Website": "site", "n_lines": 1, "text_status": "lines of work from website",
            "first_text": "website", "site_match": "yes", "site_match_evidence": "", "has_description": False})
        units = pd.DataFrame({
            "activity_id": [f"{uid}#d0" for uid in uids], "uid": uids, "Organization": orgs["Organization"],
            "activity_index": 0, "activity": list(kinds.values()), "what_happens": "work", "subject": list(kinds.values()),
            "specificity": ["area_only" if kind == "vague" else "specific" for kind in kinds.values()],
            "prominence": "core", "text_source": "website", "state": "text", "unit_kind": "line of work",
            "evidence": "We work"})
        scores = pd.DataFrame([{"activity_id": f"{uid}#d0", "node_id": node, "prob": KINDS[kind][0].get(node, 0.05)}
                               for uid, kind in kinds.items() for node in nodes["node_id"]])
        checks = listed_entries(scores, nodes, settings)
        kind_of = checks["activity_id"].str.removesuffix("#d0").map(kinds)
        checks = checks.assign(answer=[KINDS[kind][1][node] for kind, node in zip(kind_of, checks["node_id"])],
                               missing="nothing", difficult=False, reason="because", better_id="", missing_entry="",
                               text_quality=np.where(kind_of == "vague", "generic", "specific"), answered=True)
        deep = deepest.drop(columns=["Definition", "question"]).assign(activity_id=units["activity_id"][0], prob=0.05)
        tables = {"nodes": nodes, "deepest_entries": deepest, "orgs": orgs, "units": units, "scores": scores,
                  "checks": checks, "deepest_scores": deep}
        for table, rows in tables.items():
            rows.to_parquet(folder / f"{table}.parquet")
        export, _ = build_export(orgs, units, nodes, deepest, scores, checks, deep, name, "c1", settings)
        write_export(export, folder / "export", settings)

        # the labeller agrees with the mapping, except that it finds Trees in the vague text
        labels = scores.assign(answer="no").merge(nodes[["node_id", "level", *settings.levels]], on="node_id")
        said_yes = {"trees": ["t000", "t002", "t004"], "solar": ["t001", "t003", "t006"], "vague": ["t000", "t002", "t004"],
                    "bees": ["t000", "t002"], "nothing": []}
        kind_of = labels["activity_id"].str.removesuffix("#d0").map(kinds)
        labels.loc[[node in said_yes[kind] for node, kind in zip(labels["node_id"], kind_of)], "answer"] = "yes"
        labels_folder = folder / "labels"
        labels_folder.mkdir()
        labels.assign(text_quality="specific", reason="because").to_parquet(labels_folder / "activity_labels.parquet")
        org_labels = labels[["node_id", "answer"]].assign(uid=labels["activity_id"].str.removesuffix("#d0"), yes_description=False)
        org_labels.to_parquet(labels_folder / "org_labels.parquet")
        units.to_parquet(labels_folder / "units.parquet")
        scores.to_parquet(labels_folder / "jev_scores.parquet")
        units[["activity_id"]].assign(text_quality="specific").to_parquet(labels_folder / "calls.parquet")
        (labels_folder / "run.json").write_text(json.dumps(
            {"model": "anthropic/claude-opus-5.5", "effort": "high", "prompt_version": "l1", "run_date": "2026-12-17",
             "list_floor": 0.1, "check_share": 0}))

        step = {"spent_usd": 1.5, "spent_in_all_usd": 1.5, "answers_from": {"new calls": 3, "not answered": 0}}
        record = {"run": name, "run_date": "2026-12-26", "previous_run": previous and str(previous),
                  "method": {"taxonomy_file": "taxonomy.xlsx"}, "files": {table: f"{table}.parquet" for table in tables},
                  "steps": {"full_pass": step, "checker": step},
                  "label_runs": {"test": {"labels_folder": str(labels_folder), "measured_on": str(folder)}}}
        if previous:       # an update run labels nothing: it keeps the earlier run's test
            record["label_runs"] = json.loads((previous / "run.json").read_text())["label_runs"]
        (folder / "run.json").write_text(json.dumps(record))
        return folder

    return make


ORGS = {"a": "trees", "b": "trees", "c": "solar", "d": "vague", "e": "bees", "f": "nothing"}


def test_every_report_builds(make_run, settings, tmp_path):
    folder, page = make_run("first", ORGS), {"progress_url": "https://example.org/p"}
    for report in (inputs_report, quality_report, improvement_report):
        text = report.build_report(folder, tmp_path / "pages", settings, page).read_text()
        assert text.startswith("<!DOCTYPE html>") and "https://example.org/p" in text
        assert "Pillar" not in text and "One Earth" not in text        # the level names come from the settings
    quality = (tmp_path / "pages" / quality_report.PAGE_FILE).read_text()
    assert "What the AI checker adds" in quality and "What each step cost" in quality
    candidates = pd.read_csv(tmp_path / "pages" / improvement_report.CANDIDATES_FILE)
    assert candidates["uid"].tolist() == ["d"]


def test_report_1_gives_each_organization_one_fix(make_run, settings, tmp_path):
    folder = make_run("first", ORGS)
    orgs = pd.read_parquet(folder / "orgs.parquet").set_index("uid")
    described = "lines of work from description"
    # a keeps its website; the others each lack website text for another reason
    orgs.loc["b", ["text_status", "first_text", "Website"]] = [described, "description", None]
    orgs.loc["c", ["text_status", "first_text"]] = [described, "description"]
    orgs.loc["d", ["text_status", "first_text"]] = [described, "website"]
    orgs.loc["e", ["text_status", "site_match"]] = ["site is another organization's", "no"]
    # an unclear website counts only when we use its text
    orgs.loc[["a", "b"], "site_match"] = "unclear"
    orgs.reset_index().to_parquet(folder / "orgs.parquet")

    # Report 1 comes before the mapping: only the organizations and their texts are there yet
    for item in ("run.json", "export", "scores.parquet", "checks.parquet"):
        (folder / item).rename(tmp_path / item)
    text = inputs_report.build_report(folder, tmp_path / "pages", settings, {}).read_text()
    assert "(1 wrong, 1 unclear)" in text
    fixes = pd.read_csv(tmp_path / "pages" / inputs_report.FIX_LIST_FILE).set_index("uid")
    assert fixes["what_to_do"].to_dict() == {"b": inputs_report.FIND, "c": inputs_report.COLLECT, "d": inputs_report.READ,
                                             "e": inputs_report.REPLACE}
    assert fixes["mapped_from"]["e"] == inputs_report.NOTHING


def test_websites_help_only_when_they_do(make_run, settings):
    run = load_run(make_run("first", ORGS), settings)
    orgs, in_solution = run["orgs"], run["matched"][:, run["columns"]["Solution"]].any(1)
    for website_orgs, says_so in [(["a", "b"], True), (["e", "f"], False), (list(ORGS), False)]:
        on_website = orgs["uid"].isin(website_orgs)
        orgs["text_status"] = np.where(on_website, "lines of work from website", "lines of work from description")
        text = " ".join(match_rate_section(orgs, run["matched"].any(1), in_solution, settings))
        assert ("more often</h2>" in text) == says_so
        assert ("a website may help less" in text) == says_so


def test_an_update_run_shows_the_comparison_and_the_earlier_test(make_run, settings, tmp_path):
    first = make_run("first", ORGS)
    update = make_run("update", {**ORGS, "g": "solar"}, previous=first)
    text = quality_report.build_report(update, tmp_path / "pages", settings, {}).read_text()
    assert "Mapping Quality Report: accuracy and coverage</h1>" in text
    assert "6 organizations. Nothing changed for them." in text and "New:</b> 1." in text
    assert "What changed since the previous run" in text and "What the AI checker adds" not in text
    assert "a sample of 6" in text and "carried forward" in text


def test_a_first_mapping_is_compared_with_an_earlier_one(make_run, settings, tmp_path):
    folder = make_run("first", ORGS)
    # the earlier mapping found Trees at one organization and used one name this taxonomy doesn't have
    earlier = {"short": "the dashboard", "date": "2026-10-24", "text_note": "Both read websites.", "about": "Made by hand.",
               "renamed": "None.", "dropped_note": "", "wording_note": "None.",
               "matches": pd.DataFrame({"uid": ["a", "b"], "level": "Solution", "name": ["Trees", "Old name"]})}
    text = quality_report.build_report(folder, tmp_path / "pages", settings, {}, earlier).read_text()
    assert "Dashboard, mapped 24 October 2026" in text and "New mapping, 26 December 2026" in text
    assert "October dashboard: 17%" in text                    # one of six organizations reached a Solution
    assert "1 at the Solution level (Old name" in text
    # it has no deepest level, so the page doesn't say that 0% of its organizations reach one
    assert "Below the Solutions:" not in text
    earlier["matches"].loc[2] = ["a", settings.deepest_level, "Oaks"]
    text = quality_report.build_report(folder, tmp_path / "pages", settings, {}, earlier).read_text()
    assert "Below the Solutions:" in text and "16.7% of all organizations reach a" in text
    # an update run is compared with its previous run only
    update = make_run("update", ORGS, previous=folder)
    with pytest.raises(ValueError, match="previous run"):
        quality_report.build_report(update, tmp_path / "pages", settings, {}, earlier)


@pytest.mark.parametrize("lo, hi, word", [(0.1, 5, "higher"), (-5, -0.1, "lower"), (-1, 1, "no clear change")])
def test_a_change_counts_only_when_its_range_excludes_zero(lo, hi, word):
    assert verdict(pd.Series({"change_lo": lo, "change_hi": hi})) == word


def test_changed_new_and_missing_organizations_are_counted_apart(make_run, settings):
    first = make_run("first", ORGS)
    # "a" lost its Solution, "f" gained one, "g" is new, and "b" and "c" are missing
    update = make_run("update", {"a": "bees", "d": "vague", "e": "bees", "f": "solar", "g": "trees"}, previous=first)
    compared = compare_with_previous(load_run(update, settings), settings)
    text = " ".join(compared["sentences"])
    assert "In both runs:</b> 4 organizations" in text
    assert "2 have different entries; 1 gained one and 1 lost one" in text
    assert "New:</b> 1. 100% have a match" in text
    assert "2 organizations of the previous run" in text
    # the same data again: nothing changed
    again = make_run("again", ORGS, previous=first)
    compared = compare_with_previous(load_run(again, settings), settings)
    assert len(compared["sentences"]) == 1 and "Nothing changed for them" in compared["sentences"][0]
    assert compared["detail"] == []


def test_precision_and_recall_against_the_labels(make_run, settings):
    folder = make_run("first", ORGS)
    test = load_test_sample(json.loads((folder / "run.json").read_text())["label_runs"]["test"], settings)
    solutions = (test["nodes"]["level"] == "Solution").to_numpy()
    right = (test["matched"] & test["labelled"])[:, solutions].sum()
    # Trees twice and Solar once are right; the vague text's Trees is missed
    assert (right, test["matched"][:, solutions].sum(), test["labelled"][:, solutions].sum()) == (3, 3, 4)


def test_stops_and_their_reasons(make_run, settings):
    work = stopped_work.load_stopped_work(make_run("first", ORGS), settings)
    stops = work["stopped"].set_index("uid")
    assert sorted(stops.index) == ["d", "e"]
    assert stops.loc["d", "answer"] == "partly_general" and pd.isna(stops.loc["e", "answer"])
    # a vague line doesn't count toward topics
    assert work["topic_lines"]["uid"].tolist() == ["e"]


def test_subjects_that_differ_only_in_case_or_plural_count_once():
    assert {stopped_work.subject_key(s) for s in ["River cleanups", "river  cleanup"]} == {"river cleanup"}
    assert stopped_work.subject_key("Native species") == "native species"


def test_an_organization_that_reaches_a_solution_with_other_work_is_not_subtracted_from_the_stops(settings):
    entry = {"Sector": "Land", "Cluster": "Growing"}
    # "a" has specific work without a Solution but reaches Trees with other work; "b" and "c" stop; "d" reaches Trees
    paths = pd.DataFrame([{**entry, "uid": uid, "Solution": name} for uid, name in
                          [("a", None), ("a", "Trees"), ("b", None), ("c", None), ("d", "Trees")]])
    stops = pd.DataFrame([{**entry, "uid": uid} for uid in ["b", "c"]])
    missing = pd.DataFrame([{**entry, "uid": uid} for uid in ["a", "b", "b"]])
    row = improvement_headline.specific_work_table({"paths": paths, "stops": stops}, missing, settings).iloc[0]
    assert (row["orgs"], row["specific"], row["other"]) == (4, 2, 1)
    assert (row["specific_share"], row["other_share"]) == (50, 25)


def test_the_estimate_counts_organizations_not_stops(settings):
    # one of four test organizations has two stops under a wrong entry; another has one stop with vague text
    sample = pd.DataFrame({"uid": ["a", "a", "b"]})
    test = {"orgs": ["a", "b", "c", "d"], "draws": np.array([[0, 1, 2, 3], [2, 2, 3, 3]])}
    tested = improvement_headline.tested_stops(sample, pd.Series(["wrong", "wrong", "partly_general"]), test, 1000)
    assert (tested["n"], tested["n_wrong_orgs"], tested["wrong_orgs_share"]) == (3, 1, 25)
    assert tested["estimate"] == 200 and round(tested["wrong_share"]) == 67


def test_report_4_without_any_stopped_work(make_run, settings, tmp_path):
    folder = make_run("first", {"a": "trees", "b": "solar", "c": "solar"})
    text = improvement_report.build_report(folder, tmp_path / "pages", settings, {}).read_text()
    assert "None of the 3 test organizations has such work" in text and "nan" not in text.lower().split("<script>")[0]


def test_topics_make_no_paid_call_without_approval(make_run, settings, monkeypatch):
    folder = make_run("first", ORGS)
    monkeypatch.setattr(subject_topics, "cached_subjects", lambda subjects: set())
    monkeypatch.setattr(subject_topics, "embed", lambda subjects: pytest.fail("paid for embeddings"))
    assert subject_topics.make_topics(folder, settings) is False
    assert json.loads((folder / "subject_topics/quote.json").read_text())["n_cached"] == 0
    with pytest.raises(ValueError, match="no approved cap"):
        subject_topics.make_topics(folder, settings, run=True)


def test_only_names_for_groups_that_were_sent_count():
    requests = [("T::Growing", "Category: Growing\n\nGroups:\n[C00G0] bees; hives\n[C00G1] herbs")]
    answer = {"topics": [{"group_id": "C00G0", "name": "Beekeeping"}, {"group_id": "C09G9", "name": "Invented"}]}
    names = subject_topics.read_names(requests, {"T::Growing": {"response_text": json.dumps(answer)}})
    assert names == {"C00G0": "Beekeeping"}


def test_work_with_a_place_in_the_taxonomy_is_left_out_of_missing_entries(settings):
    texts = ["1", "2", "3", "4", "5"]
    lines = pd.DataFrame({"activity_id": texts, "uid": texts, "Sector": "Land", "Cluster": "Growing", "subject_key": "bees",
                          "answer": ["no", "no", "no", "partly_specific", "partly_specific"]})
    calls = pd.DataFrame({"activity_id": texts, "uid": texts, "missing_entry": ["Bees", "", "", "", "Bees"]})
    work = {"topic_lines": lines, "calls": calls, "reaching_texts": {"2"}, "better": pd.DataFrame({"activity_id": ["3"]})}
    split = improvement_report.split_topic_lines(work, None, settings)
    # 2 matches an entry elsewhere, 3 has a better one, 4 almost fits one; 5 does too, but the checker named a missing one
    assert sorted(split["missing"]["activity_id"]) == ["1", "5"]
    assert split["widen"]["activity_id"].tolist() == ["4"]
    keep_all = replace(settings, leave_out_placed_elsewhere=False, leave_out_better_existing=False)
    split = improvement_report.split_topic_lines(work, None, keep_all)
    assert sorted(split["missing"]["activity_id"]) == ["1", "2", "3", "5"]


@pytest.fixture
def progress_tables(tmp_path):
    def write(status="to do"):
        pd.DataFrame({"stage": range(8), "status": ["done"] * 7 + [status], "date": "2026-12-26",
                      "summary": "Read `taxonomy.xlsx`", "whats_left": None}).to_csv(tmp_path / "stages.csv", index=False)
        pd.DataFrame({"stage": [1], "date": ["2026-12-26"], "decided_by": ["Tester"], "decision": ["Use <all> of them"],
                      "recorded_in": ["notes"]}).to_csv(tmp_path / "decisions.csv", index=False)
        return tmp_path

    return write


PAGE = {"run_date": "2026-12-26", "note": "A test.", "footer": ["Built by a test."], "report_urls": {1: "report1.html"}}


def test_progress_page(progress_tables, settings, tmp_path):
    text = progress_page.build_page(progress_tables(), tmp_path / "pages", settings, PAGE).read_text()
    assert "7 of 8 stages done" in text and "<b>7. Improve</b></a> (to do)" in text
    assert "<code>taxonomy.xlsx</code>" in text and "Use &lt;all&gt; of them" in text
    # Report 1 has an address; the other five report labels on the cards don't
    assert 'href="report1.html"' in text and text.count("not published yet") == 5


def test_progress_page_stops_on_a_typo(progress_tables, settings, tmp_path):
    with pytest.raises(ValueError, match="Unknown status"):
        progress_page.build_page(progress_tables("finished"), tmp_path / "pages", settings, PAGE)
