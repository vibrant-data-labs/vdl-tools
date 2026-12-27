"""A small made-up taxonomy: two sectors, with trees and crops under the first and solar under the second."""

from types import SimpleNamespace

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine import paid_steps
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import EXPORT_TABLES, MappingSettings, TuningSettings
from vdl_tools.shared_tools.taxonomy_mapping.engine.taxonomy import load_deepest, load_nodes


@pytest.fixture(autouse=True)
def every_step_needs_approval(monkeypatch):
    """The tests' quotes are all tiny. Without this, each would run as a step too small to need approval."""
    monkeypatch.setattr(paid_steps, "SMALL_STEP_USD", 0)


@pytest.fixture
def settings():
    return MappingSettings(
        project="Test", taxonomy_name="Test taxonomy", taxonomy_owner="Tester",
        level_sheets={"Sector": "Sectors", "Cluster": "Clusters", "Solution": "Solutions"},
        deepest_level="Detail", deepest_level_plural="Details", deepest_sheets=["Details"],
        deepest_name_column="Detail name", deepest_definition_column="Detail Definition", deepest_id_column="detail_id",
        id_prefixes={"taxonomy.xlsx": ("t", "td")},
        not_recommended_column="Not Recommended", not_recommended_mark="*",
        question='Is this {level} "{name}"{parent}? {definition}',
        deepest_question='Is this {level} "{name}" (in "{solution}")? {definition}',
        question_version="v1",
        children_in_question={"jev": "left out", "labeller": "left out", "checker": "left out"},
        deep_pass_from=0.1, checker_version="c1", checker_instructions="Check each entry.\n\n",
        check_band=(0.2, 0.85),
        export_files={table: f"{table}.parquet" for table in EXPORT_TABLES}
        | {"dashboard_flags": "dashboard/flags.csv", "dashboard_taxonomy": "dashboard/taxonomy.csv"},
    )


@pytest.fixture
def sheets():
    """The workbook's sheets, to change in a test before ``write_workbook``."""
    return {
        "Sectors": pd.DataFrame({"Sector": ["Land", "Energy"], "Definition": ["Land work", "Energy work"],
                                 "Exclude": [None, None], "Not Recommended": [None, None]}),
        "Clusters": pd.DataFrame({"Sector": ["Land", "Energy"], "Cluster": ["Growing", "Power"],
                                  "Definition": ["Growing things", "Making power"], "Exclude": [None, None]}),
        "Solutions": pd.DataFrame({"Sector": ["Land", "Land", "Energy"], "Cluster": ["Growing", "Growing", "Power"],
                                   "Solution": ["Trees", "Crops ", "Solar"],
                                   "Definition": ["Planting trees", "Growing crops", "Solar panels"],
                                   "Exclude": [None, None, None], "Not Recommended": [None, 1, None]}),
        "Details": pd.DataFrame({"Sector": ["Land", "Land", "Energy"], "Cluster": ["Growing", "Growing", "Power"],
                                 "Solution": ["Trees", "Trees", "Solar"], "Detail name": ["Oak", "Pine", "Rooftop"],
                                 "Detail Definition": ["Oak trees", "Pine trees", "Roof panels"]}),
    }


@pytest.fixture
def write_workbook(tmp_path):
    def write(sheets):
        path = tmp_path / "taxonomy.xlsx"
        with pd.ExcelWriter(path) as writer:
            for name, df in sheets.items():
                df.to_excel(writer, sheet_name=name, index=False)
        return path

    return write


@pytest.fixture
def taxonomy(settings, sheets, write_workbook):
    """(nodes, deepest entries). Ids: t000 Land, t001 Energy, t002 Growing, t003 Power, t004 Trees, t005 Crops, t006 Solar."""
    path = write_workbook(sheets)
    nodes = load_nodes(path, settings)
    return nodes, load_deepest(path, nodes, settings)


@pytest.fixture
def make_scores():
    """Turn {text id: {node id: score}} into the long table of scores."""
    def make(by_text):
        return pd.DataFrame([{"activity_id": text, "node_id": node, "prob": prob}
                             for text, row in by_text.items() for node, prob in row.items()],
                            columns=["activity_id", "node_id", "prob"])

    return make


class FakeCache:
    """Stands in for a prompt cache that several steps share. ``stored`` is {request id: (text, response text)}."""

    def __init__(self, stored):
        self.stored = stored

    def get_prompt_response_obj_bulk(self, given_ids_texts, request_kwargs=None):
        rows, missing = [], {}
        for given_id, text in given_ids_texts:
            stored_text, answer = self.stored.get(given_id, (None, None))
            if stored_text == text:
                row = {"given_id": given_id, "input_text": text, "response_text": answer,
                       "response_full": {"usage": {}}, "date_added": None, "date_updated": None}
                rows.append(SimpleNamespace(**row, to_dict=row.copy))
            else:
                missing[(given_id, text)] = 0
        return rows, missing

    def bulk_get_cache_or_run(self, *args, **kwargs):
        raise AssertionError("a test tried to make a call")


@pytest.fixture
def fake_cache():
    return FakeCache


@pytest.fixture
def units():
    """Two texts: a line of work and a description."""
    return pd.DataFrame({"activity_id": ["a#d0", "b#description"], "uid": ["a", "b"],
                         "unit_kind": ["line of work", "description"], "state": ["Plants oaks", "Sells solar"]})


# every answer option has to be in the labellers' instructions
ANSWERS = "`yes`, `partly_general`, `partly_specific`, `partly_adjacent`, `no`"


@pytest.fixture
def tuning():
    return TuningSettings(sample_seed=1, trial_orgs=2, first_per_tenth=1, rest_per_tenth=1, test_per_tenth=1,
                          labeller_version="l1", labeller_instructions=f"Label each entry: {ANSWERS}\n",
                          deepest_labeller_version="d1", deepest_labeller_instructions=f"Label each child: {ANSWERS}\n\n")
