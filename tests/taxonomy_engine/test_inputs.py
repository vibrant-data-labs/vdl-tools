"""Building the organizations and their texts (no S3, no paid calls)."""

import pandas as pd
import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import build_inputs

FIELDS = ["activity", "what_happens", "subject", "aim", "methods", "who_carries_it_out", "who_it_serves", "geography"]


def line(uid, source, index, activity):
    return {"activity_id": "from the extraction", "uid": uid, "name": f"Org {uid}", "text_source": source,
            "activity_index": index, **dict.fromkeys(FIELDS, "not stated"), "activity": activity}


@pytest.fixture
def tables():
    """1: website; 2: another organization's website, then its description; 3: description; 4: not extracted; 5: nothing found."""
    pool = pd.DataFrame({"uid": [1, 2, 3, 4, 5], "Organization": [f"Org {i}" for i in range(1, 6)], "Org Type": "x",
                         "Description": ["About 1", "About 2", "About 3", " ", None], "Funding": 1.0,
                         "Website": ["pool1", "pool2", "", "pool4", "pool5"], "Extra": 0})
    ext_orgs = pd.DataFrame([
        {"uid": 1, "text_source": "website", "site_matches_organization": "yes", "site_match_evidence": "its name"},
        {"uid": 2, "text_source": "website", "site_matches_organization": "no", "site_match_evidence": "other name"},
        {"uid": 2, "text_source": "description fallback", "site_matches_organization": "yes", "site_match_evidence": ""},
        {"uid": 3, "text_source": "description", "site_matches_organization": "yes", "site_match_evidence": ""},
        {"uid": 5, "text_source": "website", "site_matches_organization": "yes", "site_match_evidence": "its name"}])
    activities = pd.DataFrame([line(1, "website", 1, "B"), line(1, "website", 0, "A"), line(2, "website", 0, "wrong site"),
                               line(2, "description fallback", 0, "C"), line(3, "description", 0, "D"),
                               line(9, "website", 0, "not in the pool")])
    texts_sent = pd.DataFrame({"uid": [1, 2, 2, 3, 5],
                               "source": ["website", "website", "description fallback", "description", "website"],
                               "Website": ["given1", "given2", "", "", "given5"]})
    return pool, ext_orgs, activities, texts_sent


def test_texts_and_their_ids(tables):
    _, units = build_inputs(*tables)
    # 2 loses the other organization's line; 2 and 3 have no description text, as their lines came from it
    assert units["activity_id"].tolist() == ["1#d0", "1#d1", "2#f0", "3#d0", "1#description"]
    first = units.iloc[0]
    assert first["state"].splitlines()[:3] == ["Activity: A", "What happens: not stated", "Subject: not stated"]
    assert units["unit_kind"].value_counts().to_dict() == {"line of work": 4, "description": 1}
    assert units.iloc[-1]["state"] == "About 1" and units.iloc[-1]["text_source"] == "stored description"


def test_every_organization_keeps_a_row_and_a_reason(tables):
    orgs, _ = build_inputs(*tables)
    assert orgs["uid"].tolist() == ["1", "2", "3", "4", "5"]
    assert orgs["text_status"].tolist() == ["lines of work from website", "lines of work from description",
                                            "lines of work from description", "no text sent", "no lines of work"]
    assert orgs["n_lines"].tolist() == [2, 1, 1, 0, 0]
    assert orgs["has_description"].tolist() == [True, True, True, False, False]
    assert orgs["first_text"].tolist() == ["website", "website", "description", "none", "website"]
    assert orgs["Website"].fillna("").tolist() == ["given1", "given2", "", "pool4", "given5"]
    assert orgs["site_match"].tolist() == ["yes", "no", "yes", "", "yes"]


def test_a_wrong_site_without_a_fallback_says_so(tables):
    pool, ext_orgs, activities, texts_sent = tables
    orgs, _ = build_inputs(pool, ext_orgs, activities[activities["text_source"] != "description fallback"], texts_sent)
    assert orgs.loc[1, "text_status"] == "site is another organization's"


def test_bad_tables_are_refused(tables):
    pool, *extraction = tables
    with pytest.raises(ValueError, match="Funding"):
        build_inputs(pool.drop(columns="Funding"), *extraction)
    with pytest.raises(ValueError, match="appears twice"):
        build_inputs(pd.concat([pool, pool.head(1)]), *extraction)
