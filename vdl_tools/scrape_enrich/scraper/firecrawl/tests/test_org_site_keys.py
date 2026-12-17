"""Tests for the org id lookup (D16): id spelling and site_for_org.

The database is the in-memory SQLite of the pipeline tests, holding only the
v2 tables; sites are put there by a real pipeline run against the fake vendor.
"""

import datetime as dt

import pandas as pd
import pytest

from vdl_tools.scrape_enrich.scraper.firecrawl import pipeline as pl
from vdl_tools.scrape_enrich.scraper.firecrawl.org_site_keys import (
    normalize_org_id,
    org_ids_by_url,
    site_for_org,
)
from vdl_tools.scrape_enrich.scraper.firecrawl.tests.test_client import FakeFirecrawl, page
from vdl_tools.scrape_enrich.scraper.firecrawl.tests.test_pipeline import (
    HOME,
    KEY_HOME,
    T0,
    Db,
    md,
    scrape,
    site,
    standard_site,
)
from vdl_tools.shared_tools.database_cache.database_models.web_scraping import OrgSiteKey

OTHER = "https://other.example.net"
KEY_OTHER = "other.example.net"
UUID = "7c97f9d7-dcd2-436a-bbd8-394d5dfcc663"


@pytest.fixture
def db():
    return Db()


def stored(db) -> dict:
    return {(r.id_type, r.id_value, r.cleaned_home_key): r for r in db.all(OrgSiteKey)}


# ---------------------------------------------------------------------------
# normalize_org_id
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "id_type, id_value, expected",
    [
        ("ein", "01-0114035", ("ein", "010114035")),
        ("ein", " 010114035 ", ("ein", "010114035")),
        ("ein", 10114035, ("ein", "010114035")),  # an integer column lost the leading zero
        ("ein", 10114035.0, ("ein", "010114035")),  # and a float column
        ("ein", "12-34567890", None),  # ten digits: not an EIN
        ("ein", "941234567.0", ("ein", "941234567")),  # stringified from a float column
        ("ein", "0", None),  # placeholders, not EINs
        ("ein", "00-0000000", None),
        ("ein", "1234567", None),  # seven digits: too short even without a leading zero
        ("ein", "n/a", None),
        ("EIN", "94-1234567", ("ein", "941234567")),
        ("crunchbase", UUID.upper(), ("crunchbase", UUID)),
        ("crunchbase", f" {UUID} ", ("crunchbase", UUID)),
        ("nzi", 77, ("nzi", "77")),
        ("nzi", 77.0, ("nzi", "77")),
        ("nzi", "77", ("nzi", "77")),
        ("nzi", 77.5, None),
        ("nzi", "77.0", ("nzi", "77")),
        ("nzi", "77.5", ("nzi", "77.5")),  # a string that is not a whole number is kept as given
        (
            "linkedin",
            " Fervo-Energy ",
            ("linkedin", "Fervo-Energy"),
        ),  # other sources: stripped only
        ("ein", None, None),
        ("ein", float("nan"), None),
        ("crunchbase", "", None),
        ("crunchbase", "   ", None),
        ("crunchbase", "nan", None),
        ("", "77", None),
        (None, "77", None),
        ("nzi", True, None),
    ],
)
def test_normalize_org_id(id_type, id_value, expected):
    assert normalize_org_id(id_type, id_value) == expected


def test_the_pipeline_stores_ids_as_normalize_org_id_spells_them(db, monkeypatch):
    ids = {
        HOME: [
            ("crunchbase", UUID.upper()),
            ("ein", "94-1234567"),
            ("nzi", 77),
            ("ein", ""),
            ("ein", "00-0000000"),
        ]
    }
    warnings = []
    monkeypatch.setattr(pl.logger, "warning", lambda msg, *args: warnings.append(msg % args))
    scrape(db, standard_site(FakeFirecrawl()), org_ids=ids)
    assert any("{'ein': 2}" in w for w in warnings)
    assert set(stored(db)) == {
        ("crunchbase", UUID, KEY_HOME),
        ("ein", "941234567", KEY_HOME),
        ("nzi", "77", KEY_HOME),
    }


# ---------------------------------------------------------------------------
# site_for_org
# ---------------------------------------------------------------------------


def test_two_ids_on_one_site_both_resolve(db):
    scrape(
        db,
        standard_site(FakeFirecrawl()),
        org_ids={HOME: [("crunchbase", UUID), ("ein", "941234567")]},
    )
    by_uuid = site_for_org("crunchbase", UUID.upper(), session=db.Session())
    by_ein = site_for_org("ein", "94-1234567", session=db.Session())
    for found in (by_uuid, by_ein):
        assert found["cleaned_home_key"].tolist() == [KEY_HOME]
        row = found.iloc[0]
        assert row["final_host"] == "example.org"
        assert row["text_quality"] == "ok"
        assert (
            row["combined_text"] == db.org().combined_text
            and "home sentence" in row["combined_text"]
        )
        assert row["run_id"] == db.org().run_id


def test_one_id_on_two_historical_sites_resolves_newest_first(db):
    vendor = site(standard_site(FakeFirecrawl()), home=OTHER, links=(), about=md("other"))
    scrape(db, vendor, urls=(HOME,), org_ids={HOME: [("nzi", 77)]})
    scrape(
        db,
        vendor,
        urls=(OTHER,),
        org_ids={OTHER: [("nzi", "77")]},
        now=T0 + dt.timedelta(days=30),
    )
    found = site_for_org("nzi", 77, session=db.Session())
    assert found["cleaned_home_key"].tolist() == [KEY_OTHER, KEY_HOME]
    assert found["last_seen"].tolist() == [T0 + dt.timedelta(days=30), T0]
    assert found["combined_text"].notna().all()


def test_an_unusable_site_resolves_with_its_verdict_and_no_text(db):
    vendor = FakeFirecrawl().script(
        HOME,
        page(markdown="# example.org\n\nThis domain is for sale. Buy this domain today.", links=()),
    )
    scrape(db, vendor, org_ids={HOME: [("ein", "941234567")]})
    found = site_for_org("ein", "941234567", session=db.Session())
    assert found["text_quality"].tolist() == ["parked"]
    assert found["combined_text"].isna().all()


def test_an_unknown_or_blank_id_returns_an_empty_frame(db):
    scrape(db, standard_site(FakeFirecrawl()), org_ids={HOME: [("ein", "941234567")]})
    assert site_for_org("ein", "111111111", session=db.Session()).empty
    assert site_for_org("ein", "", session=db.Session()).empty
    assert site_for_org("crunchbase", "941234567", session=db.Session()).empty


def test_org_ids_by_url_spells_each_id_once_and_skips_blanks():
    df = pd.DataFrame({
        "url": ["https://a.org", "https://a.org", None, "https://b.org"],
        "uuid": ["AAA", "AAA", "ccc", None],
        "EIN": ["01-0114035", "010114035", "02-0000000", "na"],
    })

    ids = org_ids_by_url(df, "url", {"crunchbase": "uuid", "ein": "EIN"})

    assert ids == {"https://a.org": [("crunchbase", "aaa"), ("ein", "010114035")]}
    with pytest.raises(KeyError, match="nzi"):
        org_ids_by_url(df, "url", {"nzi": "NZI id"})
