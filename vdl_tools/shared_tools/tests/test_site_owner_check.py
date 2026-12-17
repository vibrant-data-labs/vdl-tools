"""D18: text from a site that is not the org's own is kept out of its website summary."""

from contextlib import contextmanager

import pandas as pd
import pytest

from vdl_tools.shared_tools.climate_landscape import enrichment_pipeline as ep


@contextmanager
def _no_session(*_args, **_kwargs):
    yield None


OWNERS = {"keystone": "acquirer", "solar": "unrelated", "pila": "rebrand", "north": "own", "south": "acquirer"}


def _orgs():
    return pd.DataFrame({
        "id": ["keystone", "solar", "pila", "north", "south", "none"],
        "Organization": ["KEYSTONE TOWER SYSTEMS", "SOLARSKYRISE INC", "PILA ENERGY",
                         "RIVERBEND NORTH", "RIVERBEND SOUTH", "NO WEBSITE"],
        "Website_cb_cd": ["https://keystonetowersystems.com", "https://www.solarskyrise.com", "https://pila.energy",
                          "https://riverbend.org", "https://riverbend.org", None],
        "LinkedIn": None,
    })


@pytest.fixture
def stubs(monkeypatch):
    calls = {"picked": None, "summarized": None}

    def scrape_websites(urls, **_kwargs):
        urls = list(dict.fromkeys(urls))
        return pd.DataFrame({"home_url": urls, "combined_text": [f"text of {u}" for u in urls]})

    def pick_names(rows, session, id_col, name_col, site_owner=False, **kwargs):
        assert site_owner and kwargs["text_col"] == "scraped_text"
        calls["picked"] = sorted(rows[id_col])
        ids = rows[id_col].astype(str)
        return pd.DataFrame(
            {"display_name": ids.str.title().values, "site_owner": ids.map(OWNERS).values}, index=ids.values
        )

    def summarize(df_web, **_kwargs):
        calls["summarized"] = sorted(df_web["home_url"])
        return {u: f"summary of {u}" for u in df_web["home_url"]}

    monkeypatch.setattr(ep, "get_session", _no_session)
    monkeypatch.setattr(ep, "scrape_websites_psql", scrape_websites)
    monkeypatch.setattr(ep.display_name, "pick_names", pick_names)
    monkeypatch.setattr(ep, "summarize_scraped_df", summarize)
    return calls


def test_off_site_text_is_not_summarized_and_shared_sites_blank_only_the_off_site_org(stubs):
    _, df = ep.get_website_summaries(_orgs(), site_owner_check={"id_col": "id", "name_col": "Organization"})
    # Only orgs with scraped text are asked.
    assert stubs["picked"] == ["keystone", "north", "pila", "solar", "south"]
    # Keystone (acquirer) and SolarSkyrise (unrelated) are not summarized; riverbend.org is,
    # because North owns it.
    assert stubs["summarized"] == ["https://pila.energy", "https://riverbend.org"]
    summary = dict(zip(df["id"], df["Website Summary"], strict=True))
    assert summary["pila"] == "summary of https://pila.energy"
    assert summary["north"] == "summary of https://riverbend.org"
    assert summary["south"] is None  # same site, but South says it belongs to an acquirer
    assert pd.isna(summary["keystone"]) and pd.isna(summary["solar"])
    assert dict(zip(df["id"], df["site_owner"], strict=True))["keystone"] == "acquirer"
    assert dict(zip(df["id"], df["display_name"], strict=True))["pila"] == "Pila"


def test_without_the_check_nothing_changes(stubs):
    _, df = ep.get_website_summaries(_orgs())
    assert stubs["picked"] is None
    assert len(stubs["summarized"]) == 4
    assert "site_owner" not in df.columns


def test_the_check_needs_combined_text(stubs):
    with pytest.raises(ValueError):
        ep.get_website_summaries(_orgs(), use_combined=False, site_owner_check={"id_col": "id", "name_col": "Organization"})


def test_run_pipeline_resolves_this_runs_redirects_before_the_check(monkeypatch):
    seen = {}

    def resolve_for_frame(df, uri):
        seen["resolved"] = (sorted(df["id"]), uri)
        return {"keystonetowersystems.com": {"final_domain": "acquirer.com"}}

    monkeypatch.setattr(ep.website_quality, "resolve_for_frame", resolve_for_frame)
    check = ep.with_domain_cache({"id_col": "id", "name_col": "Organization"}, _orgs(), "s3://bucket/cache.parquet")
    assert seen["resolved"] == (sorted(_orgs()["id"]), "s3://bucket/cache.parquet")
    assert check["domain_cache"]["keystonetowersystems.com"]["final_domain"] == "acquirer.com"
    assert check["id_col"] == "id"


def test_a_domain_cache_in_the_check_wins_and_no_cache_or_check_changes_nothing(monkeypatch):
    monkeypatch.setattr(ep.website_quality, "resolve_for_frame", lambda df, uri: {"from": "run"})
    assert ep.with_domain_cache({"id_col": "id", "domain_cache": {"mine": {}}}, _orgs(), "uri")["domain_cache"] == {"mine": {}}
    assert ep.with_domain_cache({"id_col": "id"}, _orgs(), None) == {"id_col": "id"}
    assert ep.with_domain_cache(None, _orgs(), "uri") is None
