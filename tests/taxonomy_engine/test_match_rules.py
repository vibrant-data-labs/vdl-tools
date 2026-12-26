"""The plain cutoff rule and the three-zone rule."""

from dataclasses import replace

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import (
    checker_yes,
    plain_cutoff_rule,
    score_matrix,
    three_zone_rule,
)

LAND, ENERGY, GROWING, POWER, TREES, CROPS, SOLAR = [f"t{i:03d}" for i in range(7)]


def matrix(nodes, make_scores, settings, row):
    units = pd.DataFrame({"activity_id": ["1#d0"], "uid": ["1"]})
    return score_matrix(nodes, units, make_scores({"1#d0": row}), settings)


def names(d, matched):
    return set(d["nodes"]["name"][matched[0]])


@pytest.mark.parametrize("row, expected", [
    # at the main cutoff: a match brings the entries above it
    ({TREES: 0.7}, {"Land", "Growing", "Trees"}),
    # nothing at the main cutoff: the fallback cutoff
    ({SOLAR: 0.5}, {"Energy", "Power", "Solar"}),
    # a match at the main cutoff switches the fallback off
    ({LAND: 0.7, SOLAR: 0.55}, {"Land"}),
    # children of a matched entry count from the child cutoff, down both levels
    ({LAND: 0.7, GROWING: 0.6, CROPS: 0.6, SOLAR: 0.65}, {"Land", "Growing", "Crops"}),
    ({LAND: 0.49}, set()),
])
def test_plain_cutoff_rule(taxonomy, make_scores, settings, row, expected):
    d = matrix(taxonomy[0], make_scores, settings, row)
    assert names(d, plain_cutoff_rule(d, settings)) == expected


@pytest.mark.parametrize("score, answer, expected", [
    (0.85, None, {"Energy", "Power", "Solar"}),        # the top of the band is accepted without a check
    (0.2, "yes", {"Energy", "Power", "Solar"}),        # the bottom of the band is read by the checker
    (0.4, "no", set()),
    (0.19, None, set()),
    # the plain rule still matches the levels above an entry the checker refused
    (0.75, "no", {"Energy", "Power"}),
])
def test_three_zone_rule(taxonomy, make_scores, settings, score, answer, expected):
    d = matrix(taxonomy[0], make_scores, settings, {SOLAR: score})
    checks = pd.DataFrame({"activity_id": ["1#d0"], "node_id": [SOLAR], "answer": [answer]})
    yes = checker_yes(d, checks if answer else checks.head(0), settings)
    assert names(d, three_zone_rule(d, yes, settings)) == expected


def test_a_pair_never_listed_for_the_checker_stops_the_run(taxonomy, make_scores, settings):
    d = matrix(taxonomy[0], make_scores, settings, {SOLAR: 0.4, TREES: 0.9})
    listed = pd.DataFrame({"activity_id": ["1#d0"], "node_id": [TREES], "answer": ["yes"]})
    with pytest.raises(ValueError, match="1 pairs in the band were never listed"):
        checker_yes(d, listed, settings)
    # a pair outside the band is allowed, and changes nothing
    narrow = replace(settings, check_band=(0.5, 0.85))
    matched = three_zone_rule(d, checker_yes(d, listed, narrow), narrow)
    assert names(d, matched) == {"Land", "Growing", "Trees"}


def test_scores_about_an_unknown_text_are_refused(taxonomy, make_scores, settings):
    units = pd.DataFrame({"activity_id": ["1#d0"], "uid": ["1"]})
    with pytest.raises(ValueError, match="not in this run"):
        score_matrix(taxonomy[0], units, make_scores({"2#d0": {SOLAR: 0.4}}), settings)
