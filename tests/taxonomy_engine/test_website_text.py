"""Website text from stored pages: which pages are kept, and in what order (no database)."""

import pandas as pd
import pytest

from vdl_tools.shared_tools.activity_extraction import website_text

ABOUT = "We plant native oaks along rivers, with local volunteers, every single spring."
TEAM = "Our team has twelve foresters who visit each of the sites that we look after."


@pytest.fixture
def text_of(monkeypatch):
    """The text of https://site.org, given stored pages [(key, text, date)], a whole-site text and recovered pages."""
    def build(pages, whole_site=None, recovered=(), website="https://site.org"):
        rows = [(key, "https://site.org", key.partition("/")[2] or "/", text, stored_at and pd.Timestamp(stored_at))
                for key, text, stored_at in pages]
        pages = pd.DataFrame(rows, columns=["page_key", "home_url", "subpath", "text", "stored_at"])
        sites = pd.DataFrame([("site.org", "https://site.org", whole_site)] if whole_site else [],
                             columns=["site_key", "home_url", "text"])
        monkeypatch.setattr(website_text, "read_stored_pages", lambda keys: (pages, sites))
        overlay = {"site.org": [{"source": "https://site.org", "subpath": path, "text": text}
                                for path, text in recovered]}
        monkeypatch.setattr(website_text, "read_overlay", lambda uri: overlay)
        return website_text.stored_website_texts([website, None, ""], "Extract.").get(website)

    return build


def test_both_spellings_of_a_site_are_read(text_of):
    text = text_of([("site.org/about", ABOUT, "2026-01-01"), ("www.site.org/team", TEAM, "2026-01-02")])
    assert ABOUT in text and TEAM in text


def test_pages_of_a_longer_host_are_not_this_sites(text_of):
    assert website_text.owning_key("site.org/about", {"site.org"}) == "site.org"
    assert website_text.owning_key("site.organic/about", {"site.org"}) is None
    assert text_of([("site.organic/about", ABOUT, "2026-01-01")]) is None


def test_a_repeated_text_is_kept_once_from_the_oldest_page(text_of):
    text = text_of([("site.org/new", ABOUT, "2026-02-01"), ("site.org/old", ABOUT, "2026-01-01"),
                    ("site.org/undated", ABOUT, None)])
    assert text == f"URL: https://site.org/old\nTEXT: {ABOUT}"


def test_error_pages_and_short_pages_are_left_out(text_of):
    error = "Access denied. You do not have permission to view this page on this server."
    assert text_of([("site.org", error, "2026-01-01"), ("site.org/a", "Hello", "2026-01-01")]) is None


def test_the_whole_sites_text_is_used_only_without_pages(text_of):
    assert TEAM in text_of([], whole_site=TEAM)
    assert TEAM not in text_of([("site.org", ABOUT, "2026-01-01")], whole_site=TEAM)


def test_recovered_pages_are_added_unless_already_there(text_of):
    text = text_of([("site.org", ABOUT, "2026-01-01")], recovered=[("again", ABOUT), ("team", TEAM)])
    assert text.count(ABOUT) == 1 and TEAM in text


def test_long_pages_and_long_sites_are_cut():
    pages = [{"text": "x" * 50_000}] * 10
    kept = website_text.cut_to_size(pages)
    assert [len(page["text"]) for page in kept] == [40_000] * 7
