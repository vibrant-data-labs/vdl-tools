"""Stages 2-3: domain-deduped scraping, text columns, junk gate."""

import pandas as pd

from vdl_tools.portfolio_comparison.enrichment.scrape import (
    scrape_texts,
    select_scrape_targets,
)

LONG = "Real org text about climate work. " * 20


def acquired_frame():
    return pd.DataFrame([
        # Customer + NZI site on different domains: both scraped.
        {"customer_row_id": "r1", "customer_url": "https://contoso.space",
         "nzi_website": "https://www.contoso.earth", "cb_website": pd.NA,
         "gt_website": pd.NA},
        # Source domain same as customer's: one scrape only.
        {"customer_row_id": "r2", "customer_url": "https://same.com",
         "nzi_website": "https://same.com/about", "cb_website": pd.NA,
         "gt_website": pd.NA},
        # LinkedIn as customer URL: platform domain, never a target.
        {"customer_row_id": "r3",
         "customer_url": "https://linkedin.com/company/woodgrove",
         "nzi_website": pd.NA, "cb_website": "https://woodgrove.example",
         "gt_website": pd.NA},
        # No URLs anywhere.
        {"customer_row_id": "r4", "customer_url": pd.NA, "nzi_website": pd.NA,
         "cb_website": pd.NA, "gt_website": pd.NA},
    ])


def test_target_selection_dedupes_and_skips_platforms():
    t = select_scrape_targets(acquired_frame()).set_index("customer_row_id")
    assert t.at["r1", "customer_domain"] == "contoso.space"
    assert t.at["r1", "source_domain"] == "contoso.earth"
    assert t.at["r2", "source_domain"] is None          # same registrable domain
    assert t.at["r3", "customer_domain"] is None        # platform never a target
    assert t.at["r3", "source_domain"] == "woodgrove.example"
    assert t.at["r4", "customer_domain"] is None


def test_self_heal_retries_alive_dead_domains(tmp_path):
    # Shared-cache lesson: a cached permanent-skip ('dead') on a domain that
    # answers a live GET gets one forced re-scrape before the verdict stands.
    calls = []

    def scraper(urls, force=False):
        from vdl_tools.scrape_enrich.scraper.scrape_websites import (
            extract_website_name,
        )

        calls.append(force)
        return pd.DataFrame([{
            "cleaned_home_key": extract_website_name(u), "home_url": u,
            "combined_text": LONG if force else None,
            "num_errors": 0 if force else 3,
        } for u in urls])

    frame = pd.DataFrame([{
        "customer_row_id": "r1", "customer_url": "https://blocked.example",
        "nzi_website": pd.NA, "cb_website": pd.NA, "gt_website": pd.NA,
    }])
    out = scrape_texts(frame, tmp_path, scraper=scraper, liveness=lambda d: True)
    assert calls == [False, True]
    assert out.iloc[0]["text_quality"] == "ok"

    # A genuinely unreachable domain is never retried.
    calls.clear()
    scrape_texts(frame, tmp_path, scraper=scraper, liveness=lambda d: False)
    assert calls == [False]


def test_scrape_texts_fans_out_and_gates(tmp_path):
    def fake_scraper(urls, force=False):
        from vdl_tools.scrape_enrich.scraper.scrape_websites import (
            extract_website_name,
        )

        texts = {
            "contoso.space": LONG,
            "contoso.earth": LONG + " earth variant",
            "same.com": "Buy this domain today!",     # parked
            "woodgrove.example": "short",               # thin
        }
        rows = []
        for url in urls:
            key = extract_website_name(url)
            match = next((t for d, t in texts.items() if d in url), None)
            rows.append({"cleaned_home_key": key, "home_url": url,
                         "combined_text": match, "num_errors": 0})
        return pd.DataFrame(rows)

    out = scrape_texts(acquired_frame(), tmp_path, scraper=fake_scraper)
    o = out.set_index("customer_row_id")
    assert o.at["r1", "text_quality"] == "ok"
    assert o.at["r1", "scraped_text_customer_url"].startswith("Real org")
    assert o.at["r1", "scraped_text_source_url"].endswith("earth variant")
    assert o.at["r2", "customer_url_quality"] == "parked"
    assert o.at["r2", "text_quality"] == "parked"       # no fallback source
    assert o.at["r3", "source_url_quality"] == "thin"
    assert o.at["r4", "text_quality"] == "no_url"
    assert (tmp_path / "scraped_texts.parquet").exists()


# GoDaddy's split-line for-sale lander (vendor pilot, Oct 2026): the domain
# sits on its own line, so no fixed marker phrase spans it. Only the shared
# gate's PARKED_PATTERNS catch it; the module's old local copy passed it as ok.
GODADDY_LANDER = (
    "###### The domain name\n## RowdyCreek.com\n###### is for sale!\n"
    "#### Get this domain\nOwn it today for $3,995, or select Lease to Own.\n"
    + "Free transaction support. Fast & easy transfers. " * 5
)
BOT_WALL = "Checking your browser before accessing the site. Verify you are human."


def test_godaddy_for_sale_lander_is_parked(tmp_path):
    def fake_scraper(urls, force=False):
        from vdl_tools.scrape_enrich.scraper.scrape_websites import (
            extract_website_name,
        )

        texts = {"rowdycreek.com": GODADDY_LANDER, "rowdycreek.org": BOT_WALL}
        return pd.DataFrame([{
            "cleaned_home_key": extract_website_name(u), "home_url": u,
            "combined_text": next(t for d, t in texts.items() if d in u),
            "num_errors": 0,
        } for u in urls])

    frame = pd.DataFrame([{
        "customer_row_id": "r1", "customer_url": "https://rowdycreek.com",
        "nzi_website": "https://rowdycreek.org", "cb_website": pd.NA,
        "gt_website": pd.NA,
    }])
    row = scrape_texts(frame, tmp_path, scraper=fake_scraper).iloc[0]
    assert row["customer_url_quality"] == "parked"
    # The source site's "blocked" verdict ranks with parked, not past it.
    assert row["source_url_quality"] == "blocked"
    assert row["text_quality"] == "parked"


def test_a_stored_firecrawl_verdict_is_used_not_reclassified(tmp_path):
    # Real-looking text that Firecrawl's stored verdict called parked: the row is parked.
    def scraper(urls, force=False):
        return pd.DataFrame([{"cleaned_home_key": "woodgrove.example", "combined_text": LONG,
                              "num_errors": 0, "stored_text_quality": "parked"}])

    acquired = acquired_frame().iloc[[2]]
    out = scrape_texts(acquired, tmp_path, scraper=scraper, self_heal=False).set_index("customer_row_id")
    assert out.at["r3", "source_url_quality"] == "parked"


def test_another_scrapers_text_quality_column_is_not_taken_as_a_verdict(tmp_path):
    def scraper(urls, force=False):
        return pd.DataFrame([{"cleaned_home_key": "woodgrove.example", "combined_text": LONG,
                              "num_errors": 0, "text_quality": "parked"}])

    acquired = acquired_frame().iloc[[2]]
    out = scrape_texts(acquired, tmp_path, scraper=scraper, self_heal=False).set_index("customer_row_id")
    assert out.at["r3", "source_url_quality"] == "ok"


def fake_firecrawl(monkeypatch, used_since):
    """Stand in for the Firecrawl pipeline: record each call, and report ``used_since`` credits spent."""
    from vdl_tools.scrape_enrich.scraper.firecrawl import pipeline

    calls = []

    def fake(urls, **kwargs):
        calls.append(kwargs)
        return pd.DataFrame({"home_url": urls, "combined_text": [LONG] * len(urls),
                             "num_errors": [0] * len(urls), "text_quality": ["ok"] * len(urls)})

    monkeypatch.setattr(pipeline, "scrape_websites_firecrawl", fake)
    monkeypatch.setattr(pipeline, "credits_used_since", lambda since: used_since)
    return calls


def test_firecrawl_scraper_keys_rows_and_retries_failures_when_forced(monkeypatch):
    from vdl_tools.portfolio_comparison.enrichment import scrape as sc

    calls = fake_firecrawl(monkeypatch, used_since=30)
    scrape = sc.firecrawl_scraper(credit_ceiling=100)
    out = scrape(["https://www.Contoso.space/"])
    scrape(["https://contoso.space"], force=True)

    assert out["cleaned_home_key"].tolist() == [sc_key("https://www.Contoso.space/")]
    assert out["stored_text_quality"].tolist() == ["ok"]
    # The retry gets only what the first pass left of the one ceiling.
    assert calls == [{"credit_ceiling": 100}, {"credit_ceiling": 70, "retry_failed_after_days": 0}]
    assert sc.scraper_for(None) is sc._default_scraper


def test_firecrawl_retry_is_skipped_once_the_ceiling_is_spent(monkeypatch):
    from vdl_tools.portfolio_comparison.enrichment import scrape as sc

    calls = fake_firecrawl(monkeypatch, used_since=100)
    scrape = sc.firecrawl_scraper(credit_ceiling=100)
    scrape(["https://contoso.space"])
    retried = scrape(["https://contoso.space"], force=True)

    assert len(calls) == 1 and retried.empty


def test_firecrawl_scraper_needs_a_ceiling():
    import pytest

    from vdl_tools.portfolio_comparison.enrichment.scrape import firecrawl_scraper

    with pytest.raises(ValueError, match="credit_ceiling"):
        firecrawl_scraper(credit_ceiling=0)


def sc_key(url):
    from vdl_tools.scrape_enrich.url_keys import extract_website_name

    return extract_website_name(url)
