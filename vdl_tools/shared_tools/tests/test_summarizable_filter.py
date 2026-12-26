"""is_summarizable: the choke point that keeps junk scrapes from ever reaching
the summarizer, so it is never asked to describe a page it can only guess at.

Regression context: before this filter existed, the summarizer was given
every non-empty scrape regardless of quality. Asked to describe a parked
domain, a bot wall, or binary mojibake, it did not reliably report seeing
nothing — it sometimes invented a plausible-sounding description from the
organization's name instead. Boy Scouts of America, scraped behind a
Cloudflare wall, was summarized as "focuses on providing youth development
programs through scouting activities"; a domain-for-sale listing for an
unrelated org was summarized as a description of that org's programs.
"""

from vdl_tools.shared_tools.web_summarization.website_summarization_psql import (
    is_summarizable,
)

REAL_PAGE = "Real org text about climate work, long enough to clear the thin threshold. " * 5
WALL = "This website uses a security service to protect against malicious bots."
PARKED = "This domain is for sale. Buy this domain today. " * 5
NOT_FOUND = "Page not found. We can't find the page you were looking for. Go to home page"
GARBLED = "".join(chr(i % 20 + 1) if i % 5 == 0 else "x" for i in range(500))


def test_real_content_is_summarizable():
    assert is_summarizable(REAL_PAGE)


def test_thin_real_content_is_still_summarizable():
    # "thin" is short, not junk -- it may still be a true, if brief, page.
    assert is_summarizable("A small but real page about our mission.")


def test_junk_classes_are_not_summarizable():
    assert not is_summarizable(WALL)
    assert not is_summarizable(PARKED)
    assert not is_summarizable(NOT_FOUND)
    assert not is_summarizable(GARBLED)
    assert not is_summarizable(None)
    assert not is_summarizable("")


def test_no_text_is_never_summarizable_regardless_of_errors():
    assert not is_summarizable(None, num_errors=0)
    assert not is_summarizable("", num_errors=5)


def test_a_stored_verdict_is_read_instead_of_reclassifying(monkeypatch):
    """The Firecrawl pipeline stores each org's verdict; the summarizer and the gate must agree on it."""
    from contextlib import contextmanager

    import pandas as pd

    from vdl_tools.shared_tools.web_summarization import website_summarization_psql as ws

    sent = {}

    class Cache:
        def __init__(self, **_kwargs):
            pass

        def bulk_get_cache_or_run(self, given_ids_texts, **_kwargs):
            sent["ids"] = sorted(source for source, _ in given_ids_texts)
            return {source: {"response_text": f"summary of {source}"} for source, _ in given_ids_texts}

    @contextmanager
    def no_session(*_args, **_kwargs):
        yield None

    monkeypatch.setattr(ws, "WebsiteSummarizationCache", Cache)
    monkeypatch.setattr(ws, "get_session", no_session)
    scraped = pd.DataFrame({
        "home_url": ["https://ok.org", "https://thin.org", "https://stored-parked.org", "https://none.org"],
        # stored-parked reads as a real page, but the scrape judged it parked: that verdict wins.
        "combined_text": [REAL_PAGE, "A small but real page about our mission.", REAL_PAGE, None],
        "text_quality": ["ok", "thin", "parked", None],
        "num_errors": [0, 0, 0, 0],
    })
    ws.summarize_scraped_df(scraped, is_combined=True)
    assert sent["ids"] == ["https://ok.org", "https://thin.org"]
