"""The rule search and the choice of the checker's band, on a small labelled sample."""

import numpy as np
import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine import band_choice, rule_search
from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import score_matrix
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import add_labels, add_organizations

LAND, ENERGY, GROWING, POWER, TREES, CROPS, SOLAR = [f"t{i:03d}" for i in range(7)]


@pytest.fixture
def make_sample(taxonomy, settings, make_scores):
    """A labelled sample from {text id: {entry: score}} and the labelled-yes (text, entry) pairs."""
    def make(by_text, yes):
        units = pd.DataFrame({"activity_id": list(by_text), "uid": [text.split("#")[0] for text in by_text]})
        d = add_organizations(score_matrix(taxonomy[0], units, make_scores(by_text), settings))
        return add_labels(d, pd.DataFrame(yes, columns=["activity_id", "node_id"]).assign(answer="yes"))

    return make


def matched_names(sample, matched, org=0):
    return set(sample["nodes"]["name"][matched[org]])


def test_best_child_and_several_hints(make_sample, settings):
    sample = make_sample({"a#d0": {GROWING: 0.7, TREES: 0.3, CROPS: 0.25}, "a#d1": {CROPS: 0.3}}, [("a#d0", TREES)])
    # the best child of the matched Cluster, from the child cutoff up
    assert matched_names(sample, rule_search.best_child(sample, settings, 0.6, 0.6, 0.6, 0.2)) == {"Land", "Growing", "Trees"}
    assert matched_names(sample, rule_search.best_child(sample, settings, 0.6, 0.6, 0.6, 0.4)) == {"Land", "Growing"}
    # Crops is hinted at by both texts, Trees by one
    assert matched_names(sample, rule_search.several_hints(sample, settings, 0.6, 0.6, 0.6, 0.25)) == {
        "Land", "Growing", "Crops"}


def test_search_measures_each_rule_and_its_pick_on_the_other_half(make_sample, settings, monkeypatch):
    # the labeller says yes from 0.5 up, so one cutoff of 0.5 is right and the plain rule's 0.6 misses half
    sample = make_sample({f"{i:02d}#d0": {SOLAR: 0.5 if i % 2 else 0.9, TREES: 0.4} for i in range(20)},
                         [(f"{i:02d}#d0", entry) for i in range(20) for entry in (SOLAR, POWER, ENERGY)])
    plain = rule_search.FAMILIES[rule_search.PLAIN]
    monkeypatch.setattr(rule_search, "FAMILIES", {
        rule_search.PLAIN: plain, "one cutoff": (rule_search.one_cutoff, [(0.3,), (0.5,), (0.7,)])})
    halves = rule_search.random_halves(20)
    searched = rule_search.search(sample, halves, settings)
    rules = searched["rules"].set_index("cutoffs")
    assert rules.loc[[(0.3,), (0.5,), (0.7,)], "Solution precision"].tolist() == [50, 100, 100]
    assert rules.loc[[(0.3,), (0.5,), (0.7,)], "Solution recall"].tolist() == [100, 100, 50]
    held = rule_search.held_out(searched, halves, settings).set_index(["goal", "family"])
    assert held.loc[("best F1", "one cutoff"), "F1"] == 100


def test_halves_are_each_used_both_ways():
    halves = rule_search.random_halves(11)
    assert halves.shape == (20, 11) and (halves[:10] == ~halves[10:]).all()


@pytest.mark.parametrize("precision, recall, elsewhere, meets", [
    (-1, 3, 0, True), (-1.1, 3, 0, False), (3, -1, 0, True), (2, 2, 0, True), (2, 1.9, 0, False), (3, 3, -2.1, False)])
def test_the_agreed_bar(settings, precision, recall, elsewhere, meets):
    change = pd.Series({"Sector precision": 0, "Sector recall": elsewhere, "Cluster precision": 0, "Cluster recall": 0,
                        "Solution precision": precision, "Solution recall": recall, "organizations matched": 0})
    assert rule_search.meets_bar(change, settings) == meets


def test_try_bands_counts_matches_calls_and_entries_read(make_sample, settings):
    sample = make_sample({"a#d0": {TREES: 0.3, CROPS: 0.4}, "a#d1": {SOLAR: 0.8}}, [("a#d0", TREES)])
    checks = pd.DataFrame({"activity_id": ["a#d0", "a#d0", "a#d1"], "node_id": [TREES, CROPS, SOLAR],
                           "answer": ["yes", "no", "no"]})
    tried = band_choice.try_bands(sample, checks, settings)
    band = tried[(0.3, 0.9)]
    assert (band["calls"][0], band["read"][0]) == (2, 3)
    assert (band_choice.matches(band)[0], band_choice.right_matches(band)[0]) == (1, 1)
    # Solar at 0.8 is accepted unread when the band ends at 0.8
    assert band_choice.matches(tried[(0.35, 0.8)])[0] == 1 and band_choice.right_matches(tried[(0.35, 0.8)])[0] == 0
    with pytest.raises(ValueError, match="never listed"):
        band_choice.try_bands(sample, checks[:2], settings)


def test_the_floor_finds_most_of_the_extra_right_matches():
    # right matches found by each floor, from 0.5 down: 9 of the 10 extra ones are found at 0.3
    found = [20, 24, 26, 28, 29, 29, 29, 30, 30]
    tried = {(floor, 0.85): {"counts": np.array([[0] * 6 + [right + 5, right, 40, 1]]), "calls": np.array([i]),
                             "read": np.array([10 * i])}
             for i, (floor, right) in enumerate(zip(band_choice.FLOORS, found))}
    assert band_choice.choose_floor(tried, np.arange(1), 0.85) == 0.3
    steps = band_choice.floor_steps(tried, 0.85, prices=(1, 0.1)).set_index("floor")
    assert steps.loc[[0.35, 0.3, 0.1], "share_found"].tolist() == pytest.approx([0.8, 0.9, 1])
    # the step to 0.4 finds 2 more, for one call ($1) and 10 entries read ($1)
    assert steps.loc[0.4, ["extra_right", "extra_wrong", "usd_per_right"]].tolist() == [2, 0, 1]
    # nothing extra to find: the highest floor
    nothing = {band: {"counts": np.array([[0] * 7 + [20, 40, 1]])} for band in tried}
    assert band_choice.choose_floor(nothing, np.arange(1), 0.85) == 0.5


def test_checker_prices_are_per_call_and_per_entry():
    checks = pd.DataFrame({"activity_id": ["a"] + ["b"] * 3})
    costs = pd.DataFrame({"activity_id": ["a", "b"], "cost_usd": [0.03, 0.05]})
    assert band_choice.checker_prices(costs, checks) == pytest.approx((0.02, 0.01))


def test_full_run_costs(taxonomy, make_scores, settings):
    scores = make_scores({"a": {TREES: 0.3, CROPS: 0.22, LAND: 0.5}, "b": {SOLAR: 0.95}})
    costs = band_choice.full_run_costs(scores, taxonomy[0], 0.85, (1, 0.1), settings).set_index("floor")
    assert costs.loc[0.3, ["calls", "read"]].tolist() == [1, 1] and costs.loc[0.2, "usd"] == pytest.approx(1.2)


def test_the_sample_check_has_its_own_request_ids(monkeypatch, units, make_scores, taxonomy, settings, tuning, tmp_path):
    seen = {}
    monkeypatch.setattr(band_choice, "run_checker", lambda *args, **options: seen.update(options, band=args[4].check_band))
    band_choice.check_labelled_sample(units, make_scores({}), *taxonomy, settings, tuning, tmp_path)
    assert seen["request_prefix"] == "tuning::" and seen["band"] == (0.1, 1.01)
