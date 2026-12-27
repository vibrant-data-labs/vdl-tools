"""The samples to label: who can be drawn, and that no organization is in two of them."""

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine.samples import draw_samples, funding_pool, hard_texts


@pytest.fixture
def pool_tables(make_scores):
    """60 organizations with three texts each; every text of o00 and o01 is a hard case."""
    uids = [f"o{i:02d}" for i in range(60)]
    orgs = pd.DataFrame({"uid": uids, "Organization": uids, "Funding": range(1, 61)})
    units = pd.DataFrame([{"activity_id": f"{uid}#d{i}", "uid": uid} for uid in uids for i in range(3)])
    scores = make_scores({text: {"t000": 0.9, "t004": 0.5, "t005": 0.5} if text[:3] in ("o00", "o01") else {"t001": 0.9}
                          for text in units["activity_id"]})
    return orgs, units, scores


def test_samples_share_no_organization_and_are_kept(pool_tables, taxonomy, settings, tuning, tmp_path):
    samples = draw_samples(*pool_tables, taxonomy[0], settings, tuning, tmp_path, used={"o59"})
    assert samples["uid"].is_unique and "o59" not in set(samples["uid"])
    assert samples["sample"].value_counts().to_dict() == {"trial": 2, "working 1": 10, "working 2": 10, "test": 10}
    # one from every funding tenth
    assert sorted(samples.loc[samples["sample"] == "test", "funding_tenth"]) == list(range(1, 11))

    # a second call reads the kept file, so it no longer matters who was used
    again = draw_samples(*pool_tables, taxonomy[0], settings, tuning, tmp_path, used=set())
    assert again[["uid", "sample"]].equals(samples[["uid", "sample"]])


def test_the_trial_takes_the_hard_cases_first(pool_tables, taxonomy, settings, tuning, tmp_path):
    samples = draw_samples(*pool_tables, taxonomy[0], settings, tuning, tmp_path)
    trial = samples[samples["sample"] == "trial"]
    # the two top-level entries take turns: one hard organization under Land, then one under Energy
    assert set(trial["main_entry"]) == {"Land", "Energy"}
    assert set(trial.loc[trial["main_entry"] == "Land", "uid"]) <= {"o00", "o01"}


def test_only_organizations_with_funding_and_a_text_can_be_drawn(pool_tables):
    orgs, units, _ = pool_tables
    orgs.loc[0, "Funding"] = 0
    pool = funding_pool(orgs, units[units["uid"] != "o01"])
    assert len(pool) == 58 and not {"o00", "o01"} & set(pool["uid"])


def test_hard_texts():
    scores = pd.DataFrame([("two unsure", "t1", 0.4, "A"), ("two unsure", "t2", 0.7, "B"),
                           ("alike, same parent", "t1", 0.95, "A"), ("alike, same parent", "t3", 0.9, "A"),
                           ("alike, other parent", "t1", 0.95, "A"), ("alike, other parent", "t2", 0.9, "B")],
                          columns=["activity_id", "node_id", "prob", "parent"])
    assert hard_texts(scores) == {"two unsure", "alike, same parent"}
