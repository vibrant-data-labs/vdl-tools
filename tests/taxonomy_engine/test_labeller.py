"""The labeller and the deepest level's labeller: what they are sent, and the labels made from their answers."""

import json
from contextlib import nullcontext
from dataclasses import replace

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine import deepest_labeller, labeller

# the entries of the made-up taxonomy: Land > Growing > Trees and Crops, Energy > Power > Solar
LAND, ENERGY, GROWING, POWER, TREES, CROPS, SOLAR = [f"t{i:03d}" for i in range(7)]


@pytest.fixture
def scores(make_scores):
    return make_scores({"a#d0": {TREES: 0.6, LAND: 0.5, CROPS: 0.1, SOLAR: 0.09}, "b#description": {SOLAR: 0.05}})


@pytest.fixture
def units(units):
    return units.assign(prominence=["core", None])


def response(answers, **extra):
    """What a labeller sends back for {entry id: answer}."""
    entries = [{"entry_id": entry, "entry_name": "", "missing": "nothing", "answer": answer, "difficult": False,
                "sibling_id": "", "reason": "read"} for entry, answer in answers.items()]
    return json.dumps({"entries": entries, **extra})


@pytest.fixture
def label(monkeypatch, fake_cache, units, scores, taxonomy, settings, tuning, tmp_path):
    """Label the two texts, both also from scratch, with a cache that holds {request id: response}."""
    nodes, deepest = taxonomy

    def run(stored):
        listed = labeller.entries_to_ask(scores, nodes, tuning)
        requests = labeller.build_requests(units, listed, nodes, set(units["activity_id"]), settings)
        cache = fake_cache({request: (requests[request], answer) for request, answer in stored.items()})
        monkeypatch.setattr(labeller, "open_session", nullcontext)
        monkeypatch.setattr(labeller, "claude_cache", lambda *args: cache)
        return labeller.run_labeller(units, scores, nodes, deepest, settings, tuning, tmp_path, from_scratch_share=1)

    return run


def test_the_list_has_entries_from_the_floor_up_and_no_scores(units, scores, taxonomy, settings, tuning):
    nodes = taxonomy[0]
    listed = labeller.entries_to_ask(scores, nodes, tuning)
    requests = labeller.build_requests(units, listed, nodes, {"b#description"}, settings)
    # b's only score is below the floor, so it is only labelled from scratch
    assert requests == {
        "B::a#d0": "TASK B\n\nLine of work:\nPlants oaks\n\nEntries to answer about:\n[t000] Sector: Land\n"
                   "[t004] Solution: Land > Growing > Trees\n[t005] Solution: Land > Growing > Crops",
        "A::b#description": "TASK A\n\nOrganization description:\nSells solar"}


def test_instructions_carry_notes_and_children(taxonomy, settings, tuning):
    noted = replace(tuning, labeller_notes={("Sector", "Land"): "Parks count."})
    examples = replace(settings, children_in_question={**settings.children_in_question, "labeller": "examples"},
                       children_may_differ=True)
    text = labeller.full_instructions(*taxonomy, examples, noted)
    assert text.startswith(tuning.labeller_instructions + "\n[t000] Sector: Land\nPath: Land\n"
                                                         "Definition: Land work\nScope note: Parks count.\n\n")
    assert "Definition: Planting trees\nDetails:\n- Oak: Oak trees\n- Pine: Pine trees\n\n" in text
    assert "Details:" not in labeller.full_instructions(*taxonomy, settings, tuning)


def test_labels_add_parents_and_the_check_compares_from_scratch(label):
    quality = {"text_quality": "specific", "missing_entry": ""}
    tables = label({"B::a#d0": response({TREES: "yes", LAND: "no", CROPS: "no", SOLAR: "yes", "t999": "yes"}, **quality),
                    "A::a#d0": response({CROPS: "yes"}, **quality),
                    "A::b#description": response({SOLAR: "yes"}, **quality)})
    labels = tables["activity_labels"].set_index("node_id")
    yes = labels[labels["answer"] == "yes"]
    assert set(yes.index) == {LAND, GROWING, TREES, ENERGY, POWER, SOLAR}
    assert labels.loc[LAND, "yes_from_child"] and labels.loc[LAND, "answer_own"] == "no"
    assert list(labels.index[labels["added"]]) == [SOLAR]           # not on the list; t999 is not in the taxonomy
    assert tables["calls"].set_index(["task", "activity_id"]).loc[("B", "a#d0"), "n_unknown"] == 1

    check = tables["check"]
    missed = check[check["missed_by_list"]]
    assert set(zip(missed["activity_id"], missed["node_id"])) == {
        ("a#d0", CROPS), ("b#description", SOLAR), ("b#description", POWER), ("b#description", ENERGY)}


def test_an_empty_answer_is_kept_as_refused(label, capsys):
    quality = {"text_quality": "specific", "missing_entry": ""}
    tables = label({"B::a#d0": response({TREES: "yes"}, **quality), "A::a#d0": "",
                    "A::b#description": response({}, **quality)})
    assert tables["calls"]["refused"].tolist().count(True) == 1
    assert "1 requests have no answer" in capsys.readouterr().out


def test_missing_calls_are_only_quoted(label):
    assert label({}) is None


def test_an_organization_takes_the_answer_closest_to_yes(units):
    labels = pd.DataFrame({"activity_id": ["a#d0", "a#d1", "a#d0", "a#d1"], "node_id": [TREES, TREES, CROPS, CROPS],
                           "answer": ["partly_specific", "yes", "no", "partly_general"], "difficult": [True, False] * 2})
    units = pd.DataFrame({"activity_id": ["a#d0", "a#d1"], "uid": "a", "unit_kind": "line of work",
                          "prominence": ["core", "peripheral"]})
    out = labeller.organization_labels(labels, units).set_index("node_id")
    assert out["answer"].to_dict() == {TREES: "yes", CROPS: "partly_general"}
    assert out.loc[TREES, "n_yes_lines"] == 1 and not out.loc[TREES, "yes_core"] and out.loc[TREES, "difficult"]


def test_instructions_must_explain_every_answer(units, scores, taxonomy, settings, tuning, tmp_path):
    # Drawdown's older instructions for the deepest level call one answer `partly_definition`
    old = replace(tuning, labeller_instructions="`yes`, `partly_general`, `partly_definition`, `no`")
    with pytest.raises(ValueError, match="partly_specific, partly_adjacent"):
        labeller.run_labeller(units, scores, *taxonomy, settings, old, tmp_path)


# ---------------------------------------------------------------------------
# The deepest level
# ---------------------------------------------------------------------------

@pytest.fixture
def parent_labels(taxonomy, settings):
    """Yes on Trees (two children) and Crops (none) for the first text."""
    labels = pd.DataFrame({"activity_id": "a#d0", "node_id": [TREES, CROPS, LAND, SOLAR],
                           "answer": ["yes", "yes", "yes", "no"]})
    return labels.merge(taxonomy[0][["node_id", "level", *settings.levels]], on="node_id")


def test_children_are_asked_about_under_each_yes(monkeypatch, fake_cache, units, parent_labels, taxonomy, settings,
                                                 tuning, tmp_path):
    nodes, deepest = taxonomy
    oak, pine = deepest["detail_id"][:2]
    asked = []

    def cache(session, instructions, *args):
        asked.append(instructions)
        return fake_cache({f"{TREES}::a#d0": ("Line of work:\nPlants oaks", response({oak: "yes", "td999": "yes"}))})

    monkeypatch.setattr(deepest_labeller, "open_session", nullcontext)
    monkeypatch.setattr(deepest_labeller, "claude_cache", cache)
    tables = deepest_labeller.run_deepest_labeller(units, parent_labels, nodes, deepest, settings, tuning, tmp_path)
    # Crops has no children, so only Trees is asked about; Pine was skipped by the labeller
    assert asked == [tuning.deepest_labeller_instructions
                     + "## The Solution\n\n[t004] Solution: Trees\nPath: Land > Growing > Trees\nDefinition: Planting trees"
                       f"\n\n## Its Details\n\n[{oak}] Detail: Oak\nDefinition: Oak trees\n\n[{pine}] Detail: Pine\n"
                       "Definition: Pine trees\n"]
    assert tables["answers"].set_index("detail_id")["answer"].to_dict() == {oak: "yes", pine: "missing"}


def test_deepest_cutoffs(settings):
    answers = pd.DataFrame({"activity_id": "a#d0", "uid": "a", "node_id": TREES, "detail_id": ["oak", "pine"],
                            "answer": ["yes", "no"]})
    # Solar was matched by mistake, so its child is wrong as mapped, but is not under a right parent
    matches = pd.DataFrame({"activity_id": "a#d0", "uid": "a", "node_id": [TREES, SOLAR]})
    scores = pd.DataFrame({"activity_id": "a#d0", "node_id": [TREES, TREES, SOLAR], "detail_id": ["oak", "pine", "roof"],
                           "prob": [0.9, 0.6, 0.8]})
    table = deepest_labeller.deepest_cutoffs(answers, matches, scores, ["a", "b"], settings, cutoffs=(0.5, 0.7))
    precision = table[table["measure"] == "precision"].set_index(["way", "cutoff"])["value"].round(1).to_dict()
    assert precision == {("under the right parents", 0.5): 50, ("under the right parents", 0.7): 100,
                         ("as mapped", 0.5): 33.3, ("as mapped", 0.7): 50}
