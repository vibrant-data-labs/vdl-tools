"""Tests for the org id lookup (D16): id spelling, site_for_org and the backfill.

The database is the in-memory SQLite of the pipeline tests, holding only the
v2 tables; sites are put there by a real pipeline run against the fake vendor.
"""

import datetime as dt

import pandas as pd
import pytest

from vdl_tools.scrape_enrich.scraper.firecrawl.org_site_keys import (
    backfill_org_site_keys,
    normalize_org_id,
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


def links(*rows) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=["url", "id_type", "id_value"])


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
        ("ein", "n/a", None),
        ("EIN", "94-1234567", ("ein", "941234567")),
        ("crunchbase", UUID.upper(), ("crunchbase", UUID)),
        ("crunchbase", f" {UUID} ", ("crunchbase", UUID)),
        ("nzi", 77, ("nzi", "77")),
        ("nzi", 77.0, ("nzi", "77")),
        ("nzi", "77", ("nzi", "77")),
        ("nzi", 77.5, None),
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


def test_the_pipeline_stores_ids_as_normalize_org_id_spells_them(db):
    ids = {HOME: [("crunchbase", UUID.upper()), ("ein", "94-1234567"), ("nzi", 77), ("ein", "")]}
    scrape(db, standard_site(FakeFirecrawl()), org_ids=ids)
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


# ---------------------------------------------------------------------------
# backfill_org_site_keys
# ---------------------------------------------------------------------------


def test_backfill_dry_run_counts_and_writes_nothing(db):
    scrape(db, standard_site(FakeFirecrawl()))
    report = backfill_org_site_keys(
        links(
            (HOME, "crunchbase", UUID.upper()),
            (HOME + "/", "ein", "94-1234567"),
            ("https://never-scraped.org", "ein", "111111111"),
            (HOME, "ein", "bad"),
        ),
        session=db.Session(),
    )
    assert db.all(OrgSiteKey) == []
    assert report.loc["ein"].to_dict() == {
        "ids": 2,
        "invalid_ids": 1,
        "links_to_cached_sites": 1,
        "already_linked": 0,
        "new_links": 1,
        "renormalized": 0,
        "merged": 0,
    }
    assert report.loc["crunchbase", "new_links"] == 1


def test_backfill_links_ids_to_cached_sites_and_a_second_run_adds_nothing(db):
    scrape(db, standard_site(FakeFirecrawl()))
    frame = links((HOME, "crunchbase", UUID.upper()), (HOME, "ein", "94-1234567"))
    later = T0 + dt.timedelta(days=3)
    backfill_org_site_keys(frame, session=db.Session(), dry_run=False, clock=lambda: later)
    rows = stored(db)
    assert set(rows) == {("crunchbase", UUID, KEY_HOME), ("ein", "941234567", KEY_HOME)}
    link = rows[("ein", "941234567", KEY_HOME)]
    assert (link.first_seen, link.last_seen, link.run_id) == (later, later, db.org().run_id)
    assert (link.source_url, link.final_host) == (HOME, "example.org")

    report = backfill_org_site_keys(frame, session=db.Session(), dry_run=False)
    assert report["new_links"].sum() == 0 and report["already_linked"].sum() == 2
    assert len(db.all(OrgSiteKey)) == 2
    assert site_for_org("ein", 941234567, session=db.Session())["cleaned_home_key"].tolist() == [
        KEY_HOME
    ]


def test_backfill_respells_stored_ids_and_merges_duplicates(db):
    scrape(db, standard_site(FakeFirecrawl()))
    session = db.Session()
    early, late = T0 - dt.timedelta(days=10), T0 + dt.timedelta(days=10)

    def row(id_type, id_value, first, last, run_id):
        return OrgSiteKey(
            id_type=id_type,
            id_value=id_value,
            cleaned_home_key=KEY_HOME,
            first_seen=first,
            last_seen=last,
            run_id=run_id,
        )

    session.add_all(
        [
            row("ein", "94-1234567", early, early, "old"),  # respelled, merged into the next
            row("ein", "941234567", T0, T0, "mid"),
            row("crunchbase", UUID.upper(), T0, late, "new"),  # respelled, nothing to merge
            row("crunchbase", f" {UUID.upper()}", early, T0, "older"),  # merged into the line above
        ]
    )
    session.commit()

    dry = backfill_org_site_keys(links(), session=db.Session())
    assert len(db.all(OrgSiteKey)) == 4
    assert dry.loc["ein", ["renormalized", "merged"]].tolist() == [1, 1]
    assert dry.loc["crunchbase", ["renormalized", "merged"]].tolist() == [2, 1]

    backfill_org_site_keys(links(), session=db.Session(), dry_run=False)
    rows = stored(db)
    assert set(rows) == {("ein", "941234567", KEY_HOME), ("crunchbase", UUID, KEY_HOME)}
    ein = rows[("ein", "941234567", KEY_HOME)]
    assert (ein.first_seen, ein.last_seen, ein.run_id) == (early, T0, "mid")
    cb = rows[("crunchbase", UUID, KEY_HOME)]
    assert (cb.first_seen, cb.last_seen, cb.run_id) == (early, late, "new")

    again = backfill_org_site_keys(links(), session=db.Session(), dry_run=False)
    assert again.empty or again[["renormalized", "merged"]].to_numpy().sum() == 0
