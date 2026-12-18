"""Phase 2, stages 2-3 — website scraping and scraped-text tracking.

Scrape the customer-provided site and (when its registrable domain differs)
the source-provided site for every row, via the shared Postgres-cached
scraper. Each row gets its scraped texts as columns plus a text_quality
verdict — the junk gate that feeds the held customer ask
(spec: phase2-enrichment.md §2-3 + quality gates).
"""

from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.tools.logger import logger
from vdl_tools.portfolio_comparison.intake.normalize import identity_domain
from vdl_tools.scrape_enrich.scraper.text_quality import classify_text_quality

SCRAPED_BASENAME = "scraped_texts"


def select_scrape_targets(acquired: pd.DataFrame) -> pd.DataFrame:
    """Per row: the customer site and the first source site on a DIFFERENT
    registrable domain (nzi -> cb -> gt preference, matching text-objective
    source preference). Platform domains are never scrape targets."""
    rows = []
    for _, row in acquired.iterrows():
        customer_url = row.get("customer_url")
        customer_domain = identity_domain(customer_url) if pd.notna(customer_url) else ""
        source_url = source_domain = None
        for col in ("nzi_website", "cb_website", "gt_website"):
            candidate = row.get(col)
            domain = identity_domain(candidate) if pd.notna(candidate) else ""
            if domain and domain != customer_domain:
                source_url, source_domain = str(candidate), domain
                break
        rows.append({
            "customer_row_id": row["customer_row_id"],
            "customer_scrape_url": str(customer_url) if customer_domain else None,
            "customer_domain": customer_domain or None,
            "source_scrape_url": source_url,
            "source_domain": source_domain,
        })
    return pd.DataFrame(rows)


def _default_scraper(urls: list[str], force: bool = False) -> pd.DataFrame:
    from vdl_tools.scrape_enrich.scraper.scrape_websites import scrape_websites_psql
    from vdl_tools.shared_tools.web_summarization.website_summarization_cache_psql import (
        GENERIC_ORG_WEBSITE_PROMPT_TEXT,
    )

    # Same prompt the summarization stage uses, so the scraper's token
    # budgeting matches what the LLM will actually see. force=True is the
    # self-heal path: bypass cached permanent-skips and ignore TLS (a
    # self-signed cert still fronts scrapeable content).
    return scrape_websites_psql(
        urls,
        summary_prompt=GENERIC_ORG_WEBSITE_PROMPT_TEXT,
        return_combined_res=True,
        skip_existing=not force,
        verify_ssl=not force,
    )


def firecrawl_scraper(credit_ceiling: float, **kwargs):
    """A ``scraper`` for :func:`scrape_texts` that reads and writes through the Firecrawl pipeline.

    ``scrape_websites_firecrawl`` with ``credit_ceiling`` (required, > 0; take it from a free
    ``dry_run``) and any of its other arguments in ``kwargs``. The texts it returns are the ones
    stored in ``web_pages_parsed_v2``, which the summarizer reads too, with Firecrawl's stored
    verdict as ``stored_text_quality``. ``force=True`` (the self-heal retry) re-fetches the sites
    whose last attempt failed, instead of waiting out ``retry_failed_after_days``; Firecrawl
    already skips TLS verification.

    The ceiling covers every call of the returned scraper together: the self-heal retry gets
    only what the first pass left (read from ``scrape_runs``), and is skipped when nothing is.

        scrape_texts(acquired, results_dir, scraper=firecrawl_scraper(credit_ceiling=2_000))
    """
    if not credit_ceiling or credit_ceiling <= 0:
        raise ValueError("firecrawl_scraper needs a credit_ceiling > 0; take it from a dry_run")

    started = []  # when the first call began, so later calls share its budget

    def scrape(urls: list[str], force: bool = False) -> pd.DataFrame:
        from vdl_tools.scrape_enrich.scraper.firecrawl.pipeline import (
            credits_used_since,
            scrape_websites_firecrawl,
            utcnow,
        )
        from vdl_tools.scrape_enrich.url_keys import extract_website_name

        empty = pd.DataFrame(columns=["cleaned_home_key", "combined_text", "num_errors"])
        if not urls:
            return empty
        if started:
            left = credit_ceiling - credits_used_since(started[0])
            if left <= 0:
                logger.warning("firecrawl: credit ceiling %s spent; %d URL(s) not retried",
                               credit_ceiling, len(urls))
                return empty
        else:
            started.append(utcnow())
            left = credit_ceiling
        options = {**kwargs, **({"retry_failed_after_days": 0} if force else {})}
        out = scrape_websites_firecrawl(urls, credit_ceiling=left, **options)
        # scrape_texts looks texts up by the in-house key of each URL, and takes the stored
        # verdict only under this name, so no other scraper's column can stand in for it
        return out.rename(columns={"text_quality": "stored_text_quality"}).assign(
            cleaned_home_key=out["home_url"].map(extract_website_name)
        )

    scrape.retry_note = "re-fetching through Firecrawl (retry_failed_after_days=0)"
    return scrape


def scraper_for(firecrawl_credit_ceiling: float | None = None):
    """The in-house scraper, or :func:`firecrawl_scraper` when a credit ceiling is given."""
    if firecrawl_credit_ceiling is None:
        return _default_scraper
    return firecrawl_scraper(credit_ceiling=firecrawl_credit_ceiling)


def scrape_texts(
    acquired: pd.DataFrame,
    results_dir: str | Path,
    scraper=_default_scraper,
    self_heal: bool = True,
    liveness=None,
) -> pd.DataFrame:
    """Scrape each distinct domain once; fan texts back out to rows.

    ``scraper`` is the in-house ``scrape_websites_psql`` by default; pass
    :func:`firecrawl_scraper` to read the v2 tables through Firecrawl instead.

    Self-heal (pilot lesson, 2026-08-07): the shared scrape cache carries
    permanent-skip failures from historical runs, so a 'dead' verdict is
    checked against reality — domains that answer a live GET get ONE forced
    re-scrape (in-house: cache bypassed, TLS ignored; Firecrawl: failed sites
    re-fetched now) before the verdict stands.
    """
    from vdl_tools.scrape_enrich.scraper.scrape_websites import extract_website_name

    targets = select_scrape_targets(acquired)

    url_by_domain: dict[str, str] = {}
    for _, t in targets.iterrows():
        for url_col, dom_col in (("customer_scrape_url", "customer_domain"),
                                 ("source_scrape_url", "source_domain")):
            if t[dom_col] and t[dom_col] not in url_by_domain:
                url_by_domain[t[dom_col]] = t[url_col]

    logger.info("scrape: %d distinct domains across %d rows",
                len(url_by_domain), len(targets))
    scraped = scraper(sorted(url_by_domain.values()))

    by_key: dict[str, dict] = {}

    def _ingest(frame):
        for _, s in frame.iterrows():
            n_err = s.get("num_errors")
            stored = s.get("stored_text_quality")  # only firecrawl_scraper returns it
            by_key[s["cleaned_home_key"]] = {
                "text": s.get("combined_text"),
                "num_errors": int(n_err) if pd.notna(n_err) else 0,
                "quality": stored if isinstance(stored, str) and stored else None,
            }

    def _quality(rec):
        if rec is None:
            return classify_text_quality(None, 1)
        return rec["quality"] or classify_text_quality(rec["text"], rec["num_errors"])

    _ingest(scraped)

    if self_heal:
        if liveness is None:
            from vdl_tools.portfolio_comparison.run import check_url_alive
            liveness = check_url_alive
        dead = []
        for d, url in url_by_domain.items():
            if _quality(by_key.get(extract_website_name(url))) in ("dead", "empty"):
                dead.append(d)
        alive = [d for d in dead if liveness(d)]
        if alive:
            logger.info(
                "scrape self-heal: %d dead-verdict domains answer a live GET — %s", len(alive),
                getattr(scraper, "retry_note", "forced retry (cache bypassed, TLS off)"),
            )
            _ingest(scraper([url_by_domain[d] for d in alive], force=True))

    def _lookup(url):
        if not url:
            return None, None
        rec = by_key.get(extract_website_name(url))
        return (rec["text"] if rec else None), _quality(rec)

    # Row verdict = the best verdict any of its sites earned. blocked and
    # garbled rank with parked: the site answered, but not with the org's
    # own text. On a tie the customer site's verdict is kept.
    _RANK = {"ok": 0, "thin": 1, "empty": 2,
             "parked": 3, "blocked": 3, "garbled": 3,
             "dead": 4, "no_url": 5}

    out_rows = []
    for _, t in targets.iterrows():
        cust_text, cust_q = _lookup(t["customer_scrape_url"])
        src_text, src_q = _lookup(t["source_scrape_url"])
        cust_q = cust_q if t["customer_domain"] else "no_url"
        src_q = src_q if t["source_domain"] else "no_url"
        out_rows.append({
            "customer_row_id": t["customer_row_id"],
            "customer_domain": t["customer_domain"],
            "source_domain": t["source_domain"],
            "scraped_text_customer_url": cust_text,
            "scraped_text_source_url": src_text,
            "customer_url_quality": cust_q,
            "source_url_quality": src_q,
            "text_quality": min(cust_q, src_q, key=_RANK.__getitem__),
        })
    out = pd.DataFrame(out_rows).astype(object)
    out = out.where(pd.notna(out), pd.NA)

    results_dir = Path(results_dir)
    out.to_parquet(results_dir / f"{SCRAPED_BASENAME}.parquet", index=False)
    out.to_csv(results_dir / f"{SCRAPED_BASENAME}.csv", index=False)
    logger.info("scrape quality: %s",
                out["text_quality"].value_counts(dropna=False).to_dict())
    return out
