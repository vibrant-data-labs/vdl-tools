"""A small made-up taxonomy: two sectors, with trees and crops under the first and solar under the second."""

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings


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
