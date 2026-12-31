"""The numbers behind each tuning choice, and Report 2, on a small labelled sample."""

import json
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine import rule_search, tuning_measures
from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import score_matrix, three_zone_rule
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports import tuning_charts, tuning_report
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import add_labels, add_organizations
from vdl_tools.shared_tools.taxonomy_mapping.engine.tuning_measures import CORE_FIRST, METHOD, NO_MINOR

LAND, ENERGY, GROWING, POWER, TREES, CROPS, SOLAR = [f"t{i:03d}" for i in range(7)]


@pytest.fixture
def make_sample(taxonomy, settings, make_scores):
    """A labelled sample from {text id: (kind of line, {entry: score})} and the labelled-yes (text, entry) pairs."""
    def make(texts, yes):
        units = pd.DataFrame([{"activity_id": text, "uid": text.split("#")[0], "prominence": kind,
                               "unit_kind": "line of work"} for text, (kind, _) in texts.items()])
        scores = make_scores({text: row for text, (_, row) in texts.items()})
        d = add_organizations(score_matrix(taxonomy[0], units, scores, settings))
        sample = add_labels(d, pd.DataFrame(yes, columns=["activity_id", "node_id"]).assign(answer="yes"))
        return {**sample, "draws": np.tile(np.arange(len(sample["orgs"])), (3, 1))}

    return make


def matches(sample, settings):
    """The method's matches, with a checker that says no to everything."""
    return three_zone_rule(sample, np.zeros_like(sample["S"], dtype=bool), settings)


def test_core_lines_come_first_and_minor_ones_can_be_left_out(make_sample, settings):
    sample = make_sample({
        "a#d0": ("core", {TREES: 0.9}), "a#d1": ("minor", {SOLAR: 0.9}),          # the core line has a match
        "b#d0": ("core", {TREES: 0.1}), "b#d1": ("secondary", {CROPS: 0.9}), "b#d2": ("minor", {SOLAR: 0.9})}, [("a#d0", TREES)])
    versions = tuning_measures.line_versions(matches(sample, settings), sample)
    solutions = sample["columns"]["Solution"]
    names = sample["nodes"]["name"].to_numpy()[solutions]
    found = {version: [set(names[row]) for row in m[:, solutions]] for version, m in versions.items()}
    assert found[METHOD] == [{"Trees", "Solar"}, {"Crops", "Solar"}]
    assert found[CORE_FIRST] == [{"Trees"}, {"Crops"}]
    assert found[NO_MINOR] == [{"Trees"}, {"Crops"}]


def test_what_a_check_could_still_fix(make_sample, settings):
    sample = make_sample({"a#d0": ("core", {POWER: 0.5, GROWING: 0.7}), "b#d0": ("core", {GROWING: 0.9, POWER: 0.1})},
                         [("a#d0", POWER), ("b#d0", POWER)])
    clusters = tuning_measures.measure_levels(sample, matches(sample, settings), settings)["levels"].set_index("level").loc["Cluster"]
    # Power is missed twice, once out of the band's reach; Growing is wrong twice, once accepted above the band
    assert clusters[["right", "found", "missed_in_band"]].tolist() == [2, 0, 1]
    assert clusters[["matched", "wrong", "wrong_in_band"]].tolist() == [2, 2, 1]


def test_a_check_on_another_level(make_sample, settings, tmp_path):
    sample = make_sample({
        "a#d0": ("core", {POWER: 0.4}),                    # missed today; the check says yes, rightly
        "b#d0": ("core", {GROWING: 0.7}),                  # wrong today; the check says no
        "c#d0": ("core", {TREES: 0.9, GROWING: 0.7})},     # brought by its Solution, so the check never reads it
        [("a#d0", POWER), ("a#d0", ENERGY), ("c#d0", TREES), ("c#d0", GROWING), ("c#d0", LAND)])
    answers = pd.DataFrame({"activity_id": ["a#d0", "b#d0"], "node_id": [POWER, GROWING], "answer": ["yes", "no"]})
    answers.to_parquet(tmp_path / "checks.parquet")
    pd.DataFrame({"given_id": ["x::a#d0", "x::b#d0"], "cost_usd": [0.01, 0.01]}).to_parquet(tmp_path / "usage.parquet")
    trial = {"name": "trial", "level": "Cluster", "answers": tmp_path / "checks.parquet", "band": (0.2, 0.85), "free_cutoff": 0.8}
    measured = tuning_measures.level_check(sample, matches(sample, settings), trial, {}, settings)
    facts, curve = measured["trial_facts"].iloc[0], measured["trial_curve"].set_index(["option", "start"])
    assert facts[["removed", "removed_right", "added", "added_right"]].tolist() == [1, 0, 1, 1]
    assert (facts["wrong_now"], facts["wrong_with"], facts["calls"]) == (1, 0, 2) and facts["usd"] == pytest.approx(0.02)
    assert facts["check_meets_bar"]
    # the curve holds the same check and free cutoff as the facts, and the check reading from higher up misses Power at 0.4
    assert curve.loc[("with check", 0.2), "wrong"] == 0 and curve.loc[("free cutoff", 0.8), "wrong"] == 0
    assert curve.loc[("with check", 0.5), "recall"] < curve.loc[("with check", 0.2), "recall"]

    answers[:1].to_parquet(tmp_path / "checks.parquet")
    with pytest.raises(ValueError, match="never read 1 Clusters"):
        tuning_measures.level_check(sample, matches(sample, settings), trial, {}, settings)


@pytest.mark.parametrize("level, meets", [(None, False), ("Cluster", True)])
def test_the_bar_can_be_about_another_level(settings, level, meets):
    change = pd.Series({f"{name} {measure}": 0 for name in settings.levels for measure in ("precision", "recall")}
                       | {"Cluster precision": 5, "organizations matched": 0})
    assert rule_search.meets_bar(change, settings, level) == meets


@pytest.fixture
def run_with_labels(taxonomy, settings, make_scores, tmp_path, monkeypatch):
    """An unfinished run (Jev's scores only), its labelled sample and the checker's answers on it: (folder, sources)."""
    folder, labels, checks = tmp_path / "run", tmp_path / "labels", tmp_path / "checks"
    for path in (folder, labels, checks):
        path.mkdir()
    # Solar is right at 0.7 and at 0.9; Trees at 0.3 is wrong
    texts = [f"{i:02d}#d0" for i in range(20)]
    scores = make_scores({text: {SOLAR: 0.7 if i % 2 else 0.9, POWER: 0.7, ENERGY: 0.7, TREES: 0.3} for i, text in enumerate(texts)})
    taxonomy[0].to_parquet(folder / "nodes.parquet")
    scores.to_parquet(folder / "scores.parquet")
    scores.to_parquet(labels / "jev_scores.parquet")
    pd.DataFrame({"activity_id": texts, "uid": [text[:2] for text in texts], "unit_kind": "line of work",
                  "prominence": ["core", "minor"] * 10}).to_parquet(labels / "units.parquet")
    pd.DataFrame([(text, entry, "yes") for text in texts for entry in (SOLAR, POWER, ENERGY)],
                 columns=["activity_id", "node_id", "answer"]).to_parquet(labels / "activity_labels.parquet")
    (labels / "run.json").write_text(json.dumps(
        {"list_floor": 0.1, "model": "anthropic/claude-opus-5.5", "effort": "high", "prompt_version": "l1"}))
    pd.DataFrame([(text, entry, answer) for text in texts for entry, answer in ((SOLAR, "yes"), (TREES, "no"))],
                 columns=["activity_id", "node_id", "answer"]).to_parquet(checks / "checks.parquet")
    pd.DataFrame({"activity_id": texts, "cost_usd": 0.01}).to_parquet(checks / "usage.parquet")
    (checks / "run.json").write_text(json.dumps({"model": "anthropic/claude-sonnet-5.5", "effort": "low", "check_version": "c1"}))
    monkeypatch.setattr(rule_search, "FAMILIES", {
        rule_search.PLAIN: rule_search.FAMILIES[rule_search.PLAIN], "one cutoff": (rule_search.one_cutoff, [(0.5,), (0.8,)])})
    return folder, {"labels": [labels], "checks": checks / "checks.parquet"}


CHOICES = {name: {"status": "Open"} for name in tuning_report.STANDARD_CHOICES}


def test_report_2_before_the_mapping_is_finished(run_with_labels, settings, tmp_path):
    folder, sources = run_with_labels
    tuning_measures.measure_tuning(folder, sources, settings)
    own = {"question": "A question of our own?", "without": "No", "with": "Yes", "text": "<p>Why.</p>", "status": "Turned down"}
    page = tuning_report.build_report(folder, tmp_path / "out", settings, {}, {**CHOICES, "own": own}).read_text()
    assert "Suggested: Jev scores every pair" in page and "7. A question of our own?" in page
    # the six decisions come in order, each with its own section
    starts = [page.index(f"<h2>{number}. ") for number in range(1, 8)]
    assert starts == sorted(starts)
    # one cutoff of 0.5 already finds exactly the right matches here, so the page must not claim otherwise
    assert "some rules without it do as well" in page and "no rule without it" not in page


def test_saved_numbers_are_kept_until_asked(run_with_labels, settings, capsys):
    folder, sources = run_with_labels
    saved = tuning_measures.measure_tuning(folder, sources, settings) / "levels.parquet"
    pd.DataFrame({"kept": [1]}).to_parquet(saved)
    capsys.readouterr()
    tuning_measures.measure_tuning(folder, sources, settings)
    assert "Measuring" not in capsys.readouterr().out and "kept" in pd.read_parquet(saved)
    tuning_measures.measure_tuning(folder, sources, settings, again=["levels"])
    assert "kept" not in pd.read_parquet(saved)
    with pytest.raises(ValueError, match="No such part"):
        tuning_measures.measure_tuning(folder, sources, settings, again=["level"])


def test_report_2_stops_on_unclear_choices_or_another_band(run_with_labels, settings, tmp_path):
    folder, sources = run_with_labels
    tuning_measures.measure_tuning(folder, sources, settings)
    build = lambda choices, s=settings: tuning_report.build_report(folder, tmp_path / "out", s, {}, choices)  # noqa: E731
    with pytest.raises(ValueError, match="leave out"):
        build({"scores": {"status": "Open"}})
    with pytest.raises(ValueError, match="status can be"):
        build({**CHOICES, "scores": {"status": "adopted"}})
    with pytest.raises(ValueError, match="band 0.2 to 0.85"):
        build(CHOICES, replace(settings, check_band=(0.3, 0.85)))


def test_found_and_right_keep_their_numbers_apart():
    # the lower number is written left of its dot ("l"), whichever of the two it is
    chart = tuning_charts.tradeoff_rows("Reads from", "Cost", [("0.5", "", 60, 90, 10), ("0.2", "adopted", 90, 80, 40)], start=50)
    assert "<em class='l' style='left:20.0%'>60%</em>" in chart and "<em class='l' style='left:60.0%'>80.0%</em>" in chart
    assert chart.count("track now") == 1 and "width:25.0%" in chart


def test_the_table_of_choices_shows_ranges():
    before, after = pd.Series({"value": 64.5, "lo": 60.0, "hi": 69.0}), pd.Series({"value": 75.4, "lo": 72.3, "hi": 78.5})
    cell = tuning_charts.before_after(before, after, start=50)
    assert "<u style='left:20.0%;width:18.0%;" in cell and "75.4% (95% range 72.3 to 78.5)" in cell


def test_the_shaded_area_is_our_bar(settings):
    """Every corner of the area just meets the bar, and a point just outside it does not."""
    def meets(recall, precision):
        change = pd.Series({f"{name} {m}": 0.0 for name in settings.levels for m in ("precision", "recall")}
                           | {"Cluster recall": recall, "Cluster precision": precision, "organizations matched": 0.0})
        return rule_search.meets_bar(change, settings, "Cluster")
    corners = tuning_report.bar_zone({"recall": 0, "precision": 0}, 10)
    assert all(meets(recall, precision) for recall, precision in corners)
    left, low_left, low_middle, low_right, bottom = corners[:5]
    assert not meets(left[0] - 0.1, left[1]) and not meets(low_left[0], low_left[1] - 0.1)
    assert not meets(low_middle[0] - 0.1, low_middle[1] - 0.1) and not meets(low_right[0] - 0.1, low_right[1])
    assert not meets(bottom[0], bottom[1] - 0.1)
