"""D12: the enrichment pipeline scrapes through Firecrawl into the v2 tables.

The Firecrawl pipeline, Coresignal, the credit ledger and the database are stubbed; these tests
pin what the enrichment pipeline does with their answers.
"""

from contextlib import contextmanager

import pandas as pd
import pytest

from vdl_tools.shared_tools.climate_landscape import enrichment_pipeline as ep


@contextmanager
def _no_session(*_args, **_kwargs):
    yield None


# What Firecrawl returns per site: (combined_text, text_quality, last_attempt_result, failure_reason, final_host)
SITES = {
    "good.org": ("text of good", "ok", "ok", None, "www.good.org"),
    "moved.org": ("text of moved", "ok", "ok", None, "acquirer.com"),
    "dead.org": (None, None, "gone", "dead", None),
    "parked.org": (None, "parked", "gone", None, "parked.org"),
    "flaky.org": (None, None, "unknown", "vendor_error", None),
    "cutoff.org": (None, None, None, None, None),  # a credit stop: never attempted
    "linkedin-site.org": ("text of linkedin-site", "ok", "ok", None, "linkedin-site.org"),
}
LINKEDIN_SITE = "https://linkedin-site.org"


def _orgs():
    return pd.DataFrame({
        "id": ["good", "moved", "dead", "parked", "flaky", "cutoff", "nosource"],
        "Organization": ["Good", "Moved", "Dead", "Parked", "Flaky", "Cutoff", "No Source"],
        "uuid": ["AAA", "bbb", None, None, None, None, None],
        "Website_cb_cd": [
            "https://good.org", "https://moved.org", "https://dead.org", "https://parked.org",
            "https://flaky.org", "https://cutoff.org", None,
        ],
        "LinkedIn": [f"https://www.linkedin.com/company/{name}" for name in
                     ["good", "moved", "dead", "parked", "flaky", "cutoff", "nosource"]],
    })


@pytest.fixture
def stubs(monkeypatch):
    calls = {"scrapes": [], "linkedin": None, "used": 0.0}

    def scrape(urls, *, credit_ceiling, org_ids=None, **kwargs):
        calls["scrapes"].append({"urls": list(urls), "ceiling": credit_ceiling, "org_ids": org_ids, **kwargs})
        calls["used"] += 10.0
        rows = []
        for url in dict.fromkeys(urls):
            text, verdict, result, failure, host = SITES[url.split("//")[1]]
            rows.append({
                "home_url": url, "combined_text": text, "text_quality": verdict, "num_errors": 0,
                "last_attempt_result": result, "failure_reason": failure, "final_host": host,
            })
        return pd.DataFrame(rows)

    def coresignal(urls, **_kwargs):
        calls["linkedin"] = sorted(urls)
        return pd.DataFrame({
            "original_id": [u.replace("https://www.", "https://") + "/" for u in urls],
            "website": [LINKEDIN_SITE] * len(urls),
        })

    monkeypatch.setattr(ep, "scrape_websites_firecrawl", scrape)
    monkeypatch.setattr(ep.li, "scrape_organizations_psql", coresignal)
    monkeypatch.setattr(ep, "credits_used_since", lambda since: calls["used"])
    monkeypatch.setattr(ep, "get_session", _no_session)
    monkeypatch.setattr(ep, "GLOBAL_CONFIG", {"linkedin": {"coresignal_api_key": "test"}})
    return calls


FIRECRAWL = {"credit_ceiling": 100, "org_id_columns": {"crunchbase": "uuid"}}


def test_linkedin_is_tried_only_where_firecrawl_reached_the_site_and_got_nothing_usable(stubs):
    df_web, df = ep.get_scraped_df(_orgs(), firecrawl=FIRECRAWL)

    # dead and parked had no usable text; nosource had no URL. A vendor error is retried next
    # run, and an org a credit stop cut off was never tried: neither goes to Coresignal.
    assert stubs["linkedin"] == sorted(
        f"https://www.linkedin.com/company/{n}" for n in ["dead", "parked", "nosource"]
    )
    website = df.set_index("id")["Website"]
    assert website[["dead", "parked", "nosource"]].tolist() == [LINKEDIN_SITE] * 3
    assert website[["good", "flaky", "cutoff"]].tolist() == ["https://good.org", "https://flaky.org", "https://cutoff.org"]
    # Only sites with usable text are summarized, each once.
    assert sorted(df_web["home_url"]) == ["https://good.org", LINKEDIN_SITE, "https://moved.org"]


def test_the_credit_ceiling_covers_both_scrapes_and_org_ids_go_with_each_url(stubs):
    ep.get_scraped_df(_orgs(), firecrawl=FIRECRAWL)

    first, second = stubs["scrapes"]
    assert first["ceiling"] == 100 and second["ceiling"] == 90  # 10 spent by the first
    assert first["max_errors"] == 1  # get_scraped_df's default is passed through
    assert first["org_ids"] == {"https://good.org": [("crunchbase", "aaa")], "https://moved.org": [("crunchbase", "bbb")]}
    assert "org_id_columns" not in first and second["urls"] == [LINKEDIN_SITE] * 3


def test_final_host_comes_from_the_scrape_of_the_chosen_website(stubs):
    _, df = ep.get_scraped_df(_orgs(), firecrawl=FIRECRAWL)

    final_host = df.set_index("id")["final_host"]
    assert final_host["good"] == "www.good.org" and final_host["moved"] == "acquirer.com"
    assert final_host["dead"] == "linkedin-site.org"  # its Website is now LinkedIn's site
    assert pd.isna(final_host["flaky"])


def test_no_linkedin_scrape_once_the_ceiling_is_spent(stubs):
    _, df = ep.get_scraped_df(_orgs(), firecrawl={"credit_ceiling": 10})

    assert len(stubs["scrapes"]) == 1  # the first scrape spent all 10
    assert df.set_index("id").loc["dead", "Website"] == LINKEDIN_SITE  # chosen, but not scraped


@pytest.mark.parametrize("firecrawl, message", [
    ({}, "credit_ceiling"),
    ({"credit_ceiling": 0}, "credit_ceiling"),
    ({"credit_ceiling": 5, "dry_run": True}, "dry_run=True"),
])
def test_a_run_needs_a_credit_ceiling_and_is_not_a_dry_run(stubs, firecrawl, message):
    with pytest.raises(ValueError, match=message):
        ep.get_scraped_df(_orgs(), firecrawl=firecrawl)
    assert stubs["scrapes"] == []


def test_the_site_owner_check_reads_final_host_from_the_scrape(stubs, monkeypatch):
    asked = {}

    def pick_names(rows, session, id_col, name_col, site_owner=False, **kwargs):
        asked["final_host_col"] = kwargs.get("final_host_col")
        asked["hosts"] = dict(zip(rows[id_col], rows[kwargs["final_host_col"]], strict=True))
        ids = rows[id_col].astype(str)
        owner = ids.map(lambda i: "acquirer" if i == "moved" else "own")
        return pd.DataFrame({"display_name": ids.values, "site_owner": owner.values}, index=ids.values)

    monkeypatch.setattr(ep.display_name, "pick_names", pick_names)
    monkeypatch.setattr(ep, "summarize_scraped_df", lambda df_web, **_k: {u: f"summary of {u}" for u in df_web["home_url"]})

    _, df = ep.get_website_summaries(
        _orgs(), firecrawl=FIRECRAWL, site_owner_check={"id_col": "id", "name_col": "Organization"},
    )

    assert asked["final_host_col"] == "final_host" and asked["hosts"]["moved"] == "acquirer.com"
    summary = df.set_index("id")["Website Summary"]
    assert summary["good"] == "summary of https://good.org" and pd.isna(summary["moved"])


def test_linkedin_sites_already_tried_this_run_are_not_scraped_again(stubs, monkeypatch):
    # Coresignal lists dead's own failed site (another spelling) and has no site for parked.
    sites = {"dead": "http://www.dead.org/", "nosource": LINKEDIN_SITE}

    def coresignal(urls, **_kwargs):
        stubs["linkedin"] = sorted(urls)
        return pd.DataFrame({
            "original_id": [u.replace("https://www.", "https://") + "/" for u in urls],
            "website": [sites.get(u.rsplit("/", 1)[1]) for u in urls],
        })

    monkeypatch.setattr(ep.li, "scrape_organizations_psql", coresignal)
    _, df = ep.get_scraped_df(_orgs(), firecrawl=FIRECRAWL)

    first, second = stubs["scrapes"]
    assert second["urls"] == [LINKEDIN_SITE]  # dead.org and parked.org were tried by the first
    website = df.set_index("id")["Website"]
    assert website["dead"] == "http://www.dead.org/" and website["parked"] == "https://parked.org"


def test_no_source_urls_means_no_scrape_and_no_crash(stubs):
    orgs = _orgs().assign(Website_cb_cd=None, LinkedIn=None)

    df_web, df = ep.get_scraped_df(orgs, firecrawl=FIRECRAWL)

    assert stubs["scrapes"] == [] and df_web.empty and df["final_host"].isna().all()


def test_final_host_falls_back_to_the_scraped_source_when_website_arrived_different(stubs):
    orgs = _orgs().assign(Website=lambda d: d["Website_cb_cd"].replace({"https://moved.org": "https://moved-old.org"}))

    _, df = ep.get_scraped_df(orgs, firecrawl=FIRECRAWL)

    assert df.set_index("id").loc["moved", "final_host"] == "acquirer.com"


def test_run_pipeline_holds_every_scrape_to_one_ceiling(monkeypatch):
    spent = {"credits": 0.0}
    monkeypatch.setattr(ep, "credits_used_since", lambda since: spent["credits"])
    firecrawl = {"credit_ceiling": 100, "org_id_columns": {"crunchbase": "uuid"}}

    assert ep.firecrawl_budget_left(firecrawl, since=None)["credit_ceiling"] == 100
    spent["credits"] = 70  # the scrape for orgs missing a description
    second = ep.firecrawl_budget_left(firecrawl, since=None)
    assert second == {"credit_ceiling": 30, "org_id_columns": {"crunchbase": "uuid"}}
    spent["credits"] = 100
    with pytest.raises(RuntimeError, match="used up"):
        ep.firecrawl_budget_left(firecrawl, since=None)
    assert ep.firecrawl_budget_left(None, since=None) is None
    assert ep.firecrawl_budget_left({"org_id_columns": {}}, since=None) == {"org_id_columns": {}}
