"""combine_cb_cd_li keeps the Website the summary was made from; LinkedIn's site gets its own column."""
import pandas as pd

from vdl_tools.scrape_enrich.combine_crunchbase_candid_linkedin import combine_cb_cd_li


def _orgs():
    return pd.DataFrame({
        "id": ["a", "b", "c"],
        "Organization": ["Dairy Council", "Bayou City Waterkeeper", "No Source"],
        "LinkedIn": [
            "https://www.linkedin.com/company/dairy-council",
            "https://www.linkedin.com/company/bayou-city",
            "https://www.linkedin.com/company/no-source",
        ],
        "Website_cb_cd": ["https://healthyeating.org", "https://bayoucitywaterkeeper.org", None],
        # Chosen by get_website_summaries; c had no source URL, so it got LinkedIn's site.
        "Website": ["https://healthyeating.org", "https://bayoucitywaterkeeper.org", "https://nosource.org"],
        "sectors_cb_cd": [[], [], []],
        "industries_cb_cd": [[], [], []],
        "n_Employees": ["11-50", "1-10", "1-10"],
        "logo": [None, None, None],
        "hq_address": [None, None, None],
    })


def _linkedin():
    return pd.DataFrame({
        "original_id": [
            "https://linkedin.com/company/dairy-council/",
            "https://linkedin.com/company/bayou-city/",
            "https://linkedin.com/company/no-source/",
        ],
        "website": ["https://dairycouncilofca.org", "https://linktr.ee/BayouCityWaterkeeper", "https://nosource.org"],
        "specialties": [[], [], []],
        "industry": [[], [], []],
        "profile_name": ["Dairy Council of California", "Bayou City Waterkeeper", "No Source"],
        "company_size": ["11-50 employees", "2-10 employees", "2-10 employees"],
        "image": [None, None, None],
        "hq_location": [None, None, None],
    })


def test_linkedin_does_not_replace_the_chosen_website():
    out = combine_cb_cd_li(_orgs(), _linkedin()).set_index("id")
    assert out["Website"].to_dict() == {
        "a": "https://healthyeating.org",
        "b": "https://bayoucitywaterkeeper.org",
        "c": "https://nosource.org",
    }
    assert out["Website LinkedIn"].to_dict() == {
        "a": "https://dairycouncilofca.org",
        "b": "https://linktr.ee/BayouCityWaterkeeper",
        "c": "https://nosource.org",
    }
    assert "website" not in out


def test_an_org_without_a_linkedin_match_keeps_its_website():
    li = _linkedin().iloc[:1]
    out = combine_cb_cd_li(_orgs(), li).set_index("id")
    assert out.loc["b", "Website"] == "https://bayoucitywaterkeeper.org"
    assert pd.isna(out.loc["b", "Website LinkedIn"])


def test_without_a_chosen_website_the_source_comes_first_and_linkedin_fills_blanks():
    # A caller that combines without summarizing websites first.
    out = combine_cb_cd_li(_orgs().drop(columns="Website"), _linkedin()).set_index("id")
    assert out["Website"].to_dict() == {
        "a": "https://healthyeating.org",
        "b": "https://bayoucitywaterkeeper.org",
        "c": "https://nosource.org",
    }


def test_a_blank_website_gets_linkedins_site():
    orgs = _orgs()
    orgs["Website"] = ["", None, float("nan")]
    out = combine_cb_cd_li(orgs, _linkedin()).set_index("id")
    assert out["Website"].to_dict() == {
        "a": "https://dairycouncilofca.org",
        "b": "https://linktr.ee/BayouCityWaterkeeper",
        "c": "https://nosource.org",
    }


def test_the_callers_linkedin_frame_is_left_as_it_was():
    li = _linkedin()
    before = li.copy()
    combine_cb_cd_li(_orgs(), li)
    pd.testing.assert_frame_equal(li, before)
