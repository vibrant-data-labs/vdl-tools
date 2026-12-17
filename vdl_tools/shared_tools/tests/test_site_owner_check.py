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


CHECK = {"id_col": "id", "name_col": "Organization", "final_host_col": "Final"}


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
    _, df = ep.get_website_summaries(_orgs(), site_owner_check=CHECK)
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
        ep.get_website_summaries(_orgs(), use_combined=False, site_owner_check=CHECK)



def test_the_check_needs_somewhere_to_find_redirects(stubs):
    with pytest.raises(ValueError, match="final_host_col or domain_cache"):
        ep.get_website_summaries(_orgs(), site_owner_check={"id_col": "id", "name_col": "Organization"})
