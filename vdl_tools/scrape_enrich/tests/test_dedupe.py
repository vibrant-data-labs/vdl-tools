import numpy as np
import pandas as pd

from vdl_tools.scrape_enrich.dedupe import MERGED_UIDS, combined, merge_rows


def frame():
    return pd.DataFrame({
        "uid": ["a1", "b1", "a2", "c1"],
        "Organization": ["Seabin", "Kelp Co", None, "Reef Lab"],
        "Website": ["seabin.io", "kelp.co", "seabin.io/home", None],
        "Funding_2023": [3.0e6, 1.0e5, 1.2e6, np.nan],
        "Investors": [["Blue Fund"], [], np.array(["Blue Fund", "Sea Ventures"]), None],
        "Donors": ["", "", "", ""],
    })


def test_rows_sharing_a_key_become_one_and_keep_their_lineage():
    out = merge_rows(frame(), ["a", "b", "a", "c"], funding_cols=["Funding_2023"], combine_cols=["Investors"])
    assert out["uid"].tolist() == ["a1", "b1", "c1"]  # the order each key first appears
    seabin = out.set_index("uid").loc["a1"]
    assert seabin["Organization"] == "Seabin" and seabin["Website"] == "seabin.io"  # the first row wins
    assert seabin["Funding_2023"] == 3.0e6  # the larger value, not the sum
    assert seabin["Investors"] == ["Blue Fund", "Sea Ventures"]
    assert seabin[MERGED_UIDS] == ["a2"]
    assert out.set_index("uid").loc["b1", MERGED_UIDS] == []


def test_the_first_value_that_is_not_missing_fills_a_column():
    df = frame()
    df.loc[0, "Organization"] = None
    out = merge_rows(df, ["a", "b", "a", "c"])
    assert out.set_index("uid").loc["a1", "Organization"] is None  # a2 has none either
    df.loc[2, "Organization"] = "Seabin Project"
    assert merge_rows(df, ["a", "b", "a", "c"]).set_index("uid").loc["a1", "Organization"] == "Seabin Project"


def test_a_group_can_bring_its_own_money():
    out = merge_rows(frame(), ["a", "b", "a", "c"], funding_cols=["Funding_2023"],
                     funding={"a": {"Funding_2023": 4.2e6}})
    assert out.set_index("uid").loc["a1", "Funding_2023"] == 4.2e6


def test_combined_keeps_dicts_and_drops_missing_values():
    records = [[{"ein": "1"}], [{"ein": "1"}, {"ein": "2"}], None, np.nan]
    assert combined(records) == [{"ein": "1"}, {"ein": "2"}]
    assert combined(["x", "", None, ["x", "y"]]) == ["x", "y"]


def test_a_second_merge_keeps_the_first_lineage():
    first = merge_rows(frame(), ["a", "b", "a", "c"])
    again = merge_rows(first, ["a", "a", "c"])
    assert again.set_index("uid").loc["a1", MERGED_UIDS] == ["a2", "b1"]
