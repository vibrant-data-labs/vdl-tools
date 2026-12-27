"""Settings, loading a taxonomy workbook, and Jev's questions."""

from dataclasses import replace

import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine.taxonomy import (
    add_question_text,
    build_question_sets,
    load_deepest,
    load_nodes,
)


def children(jev, labeller, checker):
    return {"jev": jev, "labeller": labeller, "checker": checker}


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

def test_prompts_must_agree_on_children_unless_intended(settings):
    mixed = children("left out", "examples", "examples")
    with pytest.raises(ValueError, match="differs between prompts"):
        replace(settings, children_in_question=mixed)
    assert replace(settings, children_in_question=mixed, children_may_differ=True).children_may_differ
    with pytest.raises(ValueError, match="can be"):
        replace(settings, children_in_question=children("some", "some", "some"))
    with pytest.raises(ValueError, match="one choice for each"):
        replace(settings, children_in_question={"jev": "left out"})


# ---------------------------------------------------------------------------
# The workbook
# ---------------------------------------------------------------------------

def test_load_nodes_ids_paths_and_flag(settings, sheets, write_workbook):
    nodes = load_nodes(write_workbook(sheets), settings)
    assert nodes["node_id"].tolist() == [f"t{i:03d}" for i in range(7)]
    assert nodes["name"].tolist() == ["Land", "Energy", "Growing", "Power", "Trees", "Crops", "Solar"]
    assert nodes.loc[0, ["Sector", "Cluster", "Solution"]].tolist() == ["Land", None, None]
    assert nodes.loc[nodes["not_recommended"], "name"].tolist() == ["Crops"]


def test_an_excluded_entry_takes_everything_under_it(settings, sheets, write_workbook):
    sheets["Sectors"].loc[1, "Exclude"] = 1
    nodes = load_nodes(write_workbook(sheets), settings)
    assert nodes["name"].tolist() == ["Land", "Growing", "Trees", "Crops"]


def test_a_mark_on_a_parent_flags_its_children(settings, sheets, write_workbook):
    # older workbooks: the parent's name carries the mark wherever it is written
    for sheet in sheets.values():
        sheet["Sector"] = sheet["Sector"].replace("Energy", "Energy*")
    path = write_workbook(sheets)
    nodes = load_nodes(path, settings)
    assert set(nodes.loc[nodes["not_recommended"], "name"]) == {"Energy", "Power", "Solar", "Crops"}
    assert load_deepest(path, nodes, settings)["not_recommended"].tolist() == [False, False, True]
    excepted = replace(settings, recommended_exceptions=["Rooftop"])
    assert not load_deepest(path, nodes, excepted)["not_recommended"].any()


def test_bad_workbooks_are_refused(settings, sheets, write_workbook):
    with pytest.raises(ValueError, match="no id prefixes"):
        load_nodes(write_workbook(sheets), replace(settings, id_prefixes={}))

    sheets["Solutions"].loc[1, "Solution"] = "Trees"
    with pytest.raises(ValueError, match="Duplicate"):
        load_nodes(write_workbook(sheets), settings)

    sheets["Solutions"].loc[1, ["Solution", "Definition"]] = ["Crops", None]
    with pytest.raises(ValueError, match="without a definition"):
        load_nodes(write_workbook(sheets), settings)


def test_load_deepest(settings, sheets, write_workbook):
    path = write_workbook(sheets)
    nodes = load_nodes(path, settings)
    deepest = load_deepest(path, nodes, settings)
    assert deepest["detail_id"].tolist() == ["td0000", "td0001", "td0002"]
    assert deepest.loc[0, "question"] == 'Is this Detail "Oak" (in "Trees")? Oak trees'

    # a parent spelled another way could never be asked about
    sheets["Details"].loc[0, "Solution"] = "Tree"
    with pytest.raises(ValueError, match="not in the taxonomy"):
        load_deepest(write_workbook(sheets), nodes, settings)


# ---------------------------------------------------------------------------
# Questions
# ---------------------------------------------------------------------------

def test_question_names_the_entries_above(settings, sheets, write_workbook):
    nodes = add_question_text(load_nodes(write_workbook(sheets), settings), settings)
    question = nodes.set_index("name")["question"]
    assert question["Land"] == 'Is this Sector "Land"? Land work'
    assert question["Trees"] == 'Is this Solution "Trees" (within Sector "Land", Cluster "Growing")? Planting trees'


def test_children_as_examples(settings, sheets, write_workbook):
    path = write_workbook(sheets)
    nodes = load_nodes(path, settings)
    examples = replace(settings, children_in_question=children("examples", "examples", "examples"))
    with pytest.raises(ValueError, match="need deepest"):
        add_question_text(nodes, examples)

    plain = add_question_text(nodes, settings).set_index("name")["question"]
    question = add_question_text(nodes, examples, load_deepest(path, nodes, settings)).set_index("name")["question"]
    assert question["Trees"].startswith(plain["Trees"] + " Examples of the work it covers: Oak; Pine. These are examples")
    # no children, or above the checked level: unchanged
    assert question["Crops"] == plain["Crops"] and question["Land"] == plain["Land"]


def test_children_as_a_complete_list_has_no_wording_yet(settings, sheets, write_workbook):
    complete = replace(settings, children_in_question=dict.fromkeys(("jev", "labeller", "checker"), "complete list"))
    with pytest.raises(NotImplementedError, match="not been written"):
        add_question_text(load_nodes(write_workbook(sheets), settings), complete)


def test_changes_to_single_entries(settings, sheets, write_workbook):
    nodes = load_nodes(write_workbook(sheets), settings)
    changed = replace(settings, entry_changes={
        ("Solution", "Solar"): {"condition": "Panels only."},
        ("Sector", "Land"): {"criteria": {"true": "It is land.", "false": "It is not."}}})
    questions = build_question_sets(add_question_text(nodes, changed), changed)["all"]
    assert questions["t006"]["instructions"].endswith("Solar panels Panels only.")
    assert questions["t000"]["criteria"] == {"true": "It is land.", "false": "It is not."}
    assert "criteria" not in questions["t001"]

    misspelled = replace(settings, entry_changes={("Sector", "Lands"): {"condition": "x"}})
    with pytest.raises(ValueError, match="matches 0 entries"):
        add_question_text(nodes, misspelled)


def test_request_groups(settings, sheets, write_workbook):
    nodes = add_question_text(load_nodes(write_workbook(sheets), settings), settings)
    grouped = replace(settings, request_groups={"A": ["Land"], "B": ["Energy"]})
    sets = build_question_sets(nodes, grouped)
    # the first group carries both upper levels and its own Solutions
    assert list(sets["A"]) == ["t000", "t001", "t002", "t003", "t004", "t005"] and list(sets["B"]) == ["t006"]
    with pytest.raises(ValueError, match="in no request group"):
        build_question_sets(nodes, replace(settings, request_groups={"A": ["Land"]}))


def test_a_group_too_big_for_one_request_is_refused(settings, sheets, write_workbook):
    nodes = add_question_text(load_nodes(write_workbook(sheets), settings), settings)
    nodes.loc[0, "question"] = "x" * 300_000
    with pytest.raises(ValueError, match="Split it"):
        build_question_sets(nodes, settings)
