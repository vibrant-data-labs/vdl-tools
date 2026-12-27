"""From scores and checker answers to the export tables."""

import json
from dataclasses import replace

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine.export import build_export, write_export

LAND, ENERGY, GROWING, POWER, TREES, CROPS, SOLAR = [f"t{i:03d}" for i in range(7)]


def text(unit_id, prominence="core"):
    is_description = unit_id.endswith("description")
    return {"activity_id": unit_id, "uid": unit_id.split("#")[0], "prominence": None if is_description else prominence,
            "unit_kind": "description" if is_description else "line of work",
            "text_source": "stored description" if is_description else "website",
            "activity": "Work", "what_happens": "It happens", "evidence": "a quote", "state": "About us"}


@pytest.fixture
def run(taxonomy, make_scores, settings):
    """
    A function that builds the export of a small run; ``changes`` are changes to the settings.

    Organization A: one text at Trees (with Oak and Pine), and one that stops at Land but scored Growing and
    Trees 0.3. B: one text at both Crops (the checker said yes) and Solar. C: nothing matches. D: no text.
    """
    nodes, deepest = taxonomy

    def build(scores=None, checks=None, **changes):
        units = pd.DataFrame([text("A#d0"), text("A#description"), text("B#d0", "minor"), text("C#d0")])
        orgs = pd.DataFrame({"uid": list("ABCD"), "Organization": ["Org A", "Org B", "Org C", "Org D"],
                             "Funding": [100.0, 50.0, None, 10.0],
                             "text_status": ["lines of work from website"] * 3 + ["no text sent"]})
        if scores is None:
            scores = make_scores({"A#d0": {LAND: 0.9, GROWING: 0.9, TREES: 0.9},
                                  "A#description": {LAND: 0.8, GROWING: 0.3, TREES: 0.3},
                                  "B#d0": {CROPS: 0.6, SOLAR: 0.95}, "C#d0": {LAND: 0.1}})
        if checks is None:
            checks = pd.DataFrame({"activity_id": ["A#description", "B#d0"], "node_id": [TREES, CROPS], "prob": [0.3, 0.6],
                                   "answer": ["no", "yes"], "answered": [False, True], "reason": [None, "It grows crops."]})
        deep = pd.DataFrame({"activity_id": "A#d0", "Sector": "Land", "Cluster": "Growing", "Solution": "Trees",
                             "Detail": ["Oak", "Pine"], "prob": [0.9, 0.8]})
        return build_export(orgs, units, nodes, deepest, scores, checks, deep, "test run", "c1, model",
                            replace(settings, **changes))

    return build


def shares(table):
    path = table[["Solution", "Detail"]].fillna("").agg(" ".join, axis=1).str.strip()
    return dict(zip(table["id"] + ": " + path, table["FundingFrac"]))


def test_funding_split_and_moved_text(run):
    tables, _ = run()
    # A: both texts end at Trees, whose share its two Details split; B: one text split over two sectors
    assert shares(tables["funding"]) == {"A: Trees Oak": 0.5, "A: Trees Pine": 0.5, "B: Crops": 0.5, "B: Solar": 0.5}
    moved = tables["text_paths"].query("activity_id == 'A#description'").iloc[0]
    assert (moved["Solution"], moved["prob"], moved["folded_from"], moved["matched_by"]) == ("Trees", 0.3, "Sector", "moved down")


def test_stopped_text_stays_when_moving_is_off(run):
    tables, summary = run(stopped_line_cutoff=None)
    a = tables["funding"].query("id == 'A'")
    assert shares(a) == {"A: ": 0.5, "A: Trees Oak": 0.25, "A: Trees Pine": 0.25}
    assert summary["stopped_lines"] == "stay where they stopped"
    # the dashboard shows it one level down as "(other)"
    levels = tables["dashboard_funding"].query("id == 'A' and cat_level == 1").iloc[0]
    assert [levels["level1"], levels["level2"]] == ["Land (other)", "No_Level_2_Land (other)"]
    assert "Land (other)" in set(tables["dashboard_taxonomy"]["name"])


def test_text_counts_weigh_the_split(run):
    tables, _ = run(stopped_line_cutoff=None, text_counts={"core": 3, "secondary": 1, "minor": 1, "description": 1})
    assert shares(tables["funding"].query("id == 'A'"))["A: "] == 0.25
    with pytest.raises(ValueError, match="no count for \\['minor'\\]"):
        run(text_counts={"core": 1, "description": 1})


def test_every_organization_has_a_status(run):
    tables, summary = run()
    assert tables["orgs"]["mapping_status"].tolist() == ["matched", "matched", "unmatched", "no text sent"]
    assert summary["checker_answers"]["band_pairs_unanswered"] == 1 and summary["paths"] == 4


def test_not_recommended_follows_the_last_entry(run):
    tables, _ = run()
    assert tables["funding"].query("not_recommended")["Solution"].tolist() == ["Crops"]
    assert tables["dashboard_flags"]["name"].tolist() == ["Crops"]


def test_explanations_say_why(run):
    evidence = run()[0]["dashboard_evidence"]
    by_solution = evidence.query("id == 'B'").set_index("Solution")["explanations"]
    crops, solar = json.loads(by_solution["Crops"])[0], json.loads(by_solution["Solar"])[0]
    assert crops["reason"].endswith("said yes: It grows crops.") and crops["path"] == ["Land", "Growing", "Crops"]
    assert solar["reason"] == "Jev scored this Solution 0.95; 0.85 or higher is accepted without a check."
    assert crops["source"] == "test run export; text=B#d0"
    # both of A's texts are behind each of its paths, the more specific one first
    oak = json.loads(evidence.query("id == 'A'")["explanations"].iloc[0])
    assert [item["evidence"].split(":")[0] for item in oak] == ["Line of work (core)", "Organization description"]


def test_scores_below_every_cutoff_change_nothing(run, make_scores):
    rows = {"A#d0": {LAND: 0.9, GROWING: 0.9, TREES: 0.9}, "A#description": {LAND: 0.8, GROWING: 0.3, TREES: 0.3},
            "B#d0": {CROPS: 0.6, SOLAR: 0.95, LAND: 0.05, GROWING: 0.19}}
    more, _ = run(scores=make_scores(rows))
    usual, _ = run()
    for name in usual:
        pd.testing.assert_frame_equal(more[name], usual[name])


def test_without_deepest_scores_paths_stop_at_the_checked_level(taxonomy, make_scores, settings):
    nodes, deepest = taxonomy
    orgs = pd.DataFrame({"uid": ["A"], "Organization": ["Org A"], "Funding": [1.0], "text_status": ["x"]})
    checks = pd.DataFrame(columns=["activity_id", "node_id", "prob", "answer", "answered", "reason"]).astype(
        {"prob": float, "answered": bool})
    tables, summary = build_export(orgs, pd.DataFrame([text("A#d0")]), nodes, deepest,
                                   make_scores({"A#d0": {TREES: 0.9}}), checks, None, "test run", "c1", settings)
    assert tables["paths"]["deepest_match"].tolist() == ["Solution"]
    assert summary["deepest_level"].startswith("missing")


def test_write_export(run, settings, tmp_path):
    tables, _ = run()
    folder = tmp_path / "export"
    write_export(tables, folder, settings)
    written = {str(file.relative_to(folder)) for file in folder.rglob("*") if file.is_file()}
    assert written == set(settings.export_files.values())
    # an empty value can come back from the file as another kind of empty
    read_back = pd.read_parquet(folder / "funding.parquet").fillna("")
    pd.testing.assert_frame_equal(read_back, tables["funding"].fillna(""))
