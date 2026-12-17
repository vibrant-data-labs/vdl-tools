"""``scrape_websites_firecrawl``: each org's website through Firecrawl into the v2 tables.

The per-org pipeline of ``docs/FIRECRAWL_ADAPTER_PLAN.md`` section 3, with the
error and refresh rules of section 6. For every home URL that is due:

1. fetch the home page (``FirecrawlClient.scrape``);
2. pick its subpages from the links Firecrawl returned, compared against the
   host the page was served from (``same_site_paths`` then ``filter_links``);
3. fetch the picks;
4. write one ``web_pages_scraped_v2`` row per page under the last-known-good
   policy, and one ``web_pages_parsed_v2`` row for the org, built by
   ``markdown_clean.combine_org`` from this run's picks only.

It writes the v2 tables and nothing else. ``web_pages_scraped`` and
``web_pages_parsed`` belong to the in-house scraper, whose ``skip_existing``
would otherwise read Firecrawl text as its own cache.

What "due" means (``is_due``), decided on the home page's row:

- never fetched: due;
- a re-fetch was asked for (``refetch_requested_at``, set by
  ``delete_cached_urls(backend="firecrawl")``): due, whatever the rules below
  say. The next attempt that reaches the site clears it, so a blocked
  re-fetch keeps the stored text and goes back to the retry schedule;
- the last attempt was good: due only when ``max_age_days`` is given and the
  stored text is older than that;
- the last attempt was a vendor error: due (the next run retries it);
- the URL names no site (``invalid_url``): never due;
- the last attempt failed and the row has no good text: due while its
  ``num_errors`` is under ``max_errors``;
- otherwise (a failed attempt, with or without older good text): due once
  ``retry_failed_after_days`` have passed since the attempt, so a blocked
  site is neither lost nor hammered.

Last known good (``_write_page``). A page's text columns (``markdown``,
``parsed_html``, ``text_quality``, ``extractor``, ``response_status_code``,
the URL and metadata columns, ``fetched_at``, ``run_id``) describe the last
fetch that was good: a 2xx answer whose verdict is ``ok`` or ``thin``. A
later attempt that is not good changes only ``last_attempt_at``,
``last_attempt_result``, ``failure_reason``, ``attempts_since_fetch`` and
``num_errors``. When a good fetch replaces different good text, the old
version goes to ``web_pages_history_v2`` first, one version per page. A row
that never held good text is simply overwritten by each attempt.

``last_attempt_result``:

    ok           2xx and the verdict is ok or thin
    gone         404, 410, a dead host, or a 2xx page that is a parked domain
    unknown      blocked, another HTTP error, a vendor error, or a 2xx page
                 that is a bot wall, garbled or empty
    invalid_url  the value names no site; nothing was sent

Subpages follow the home page. The combined text is built from the home page
and the subpages this run picked, never from every row under the home key. A
picked page that is ``gone`` leaves the text; one that is ``unknown`` keeps
its last good text in it; a page in the previous ``source_keys`` that is no
longer picked gets ``superseded_at``. A pick that ends in a vendor error is
fetched once more in the same run; if that fails too, the text is built
without it (or with its last good text) until the org is next due. When the home page itself is not good
and the org already has text, the org's text is left alone: ``gone`` marks
it ``stale_reason = home_gone``, ``unknown`` changes nothing but the attempt
columns.

Credits. A run refuses to start without a ``credit_ceiling``; get the figure
from ``dry_run=True``, which reports how many orgs are due and what they
would cost and fetches nothing. A stop (ceiling, 402, 401) ends the run:
an org cut off mid-way writes nothing and is due again next time. The run's
credits come from ``client.stats``, never from a sum over rows.

What comes back is ``scrape_websites_psql(return_combined_res=True)``'s frame:
one row per org with ``home_url`` and ``combined_text``, null when the org
has no summarizable text, plus the verdict and attempt columns and ``final_host``,
the host the home page was served from (null for an org never fetched).
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import subprocess
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from urllib.parse import urljoin

import pandas as pd
from sqlalchemy import or_

from vdl_tools.scrape_enrich.scraper.firecrawl import markdown_clean as mc
from vdl_tools.scrape_enrich.scraper.firecrawl.client import (
    DEAD,
    INVALID_URL,
    VENDOR_ERROR,
    DryRunReport,
    FirecrawlClient,
    RunStopped,
    ScrapeResult,
    _read_urls,
)
from vdl_tools.scrape_enrich.scraper.firecrawl.org_site_keys import normalize_org_id
from vdl_tools.scrape_enrich.scraper.firecrawl.site_links import same_site_paths
from vdl_tools.scrape_enrich.scraper.text_quality import classify_text_quality
from vdl_tools.scrape_enrich.url_keys import (
    check_is_single_page_websites,
    clean_website_path,
    ensure_url_scheme,
    extract_website_name,
)
from vdl_tools.shared_tools.database_cache.database_models.web_scraping import (
    OrgSiteKey,
    ScrapeRun,
    WebPagesHistoryV2,
    WebPagesParsedV2,
    WebPagesScrapedV2,
)
from vdl_tools.shared_tools.database_cache.database_utils import get_session
from vdl_tools.shared_tools.tools.logger import logger
from vdl_tools.shared_tools.web_summarization.page_choice.choose_pages import filter_links
from vdl_tools.shared_tools.web_summarization.page_choice.constants import PATHS_TO_KEEP

# Dry-run estimate per org due. Pilot phase 2 (CFT, mostly companies): 4.67 (9,348 credits for 2,000 orgs).
# D11 (ed_tracker, mostly nonprofits): 6.37 (6,463 credits for 1,015 orgs, 6.4 pages each), and 4.67
# undershot it by 30%, so the run hit its ceiling. The higher figure keeps a ceiling from the dry run safe.
CREDITS_PER_ORG = 6.4
MAX_ERRORS = 5  # scrape_websites_psql's default
MAX_PER_SUBPATH = 6  # scrape_websites_psql's default
RETRY_FAILED_AFTER_DAYS = 90  # the window website_quality trusts a liveness answer for
N_PER_COMMIT = 25  # orgs per commit
LOOKUP_CHUNK = 1000

PAGE = "page"
OK, GONE, UNKNOWN, INVALID = "ok", "gone", "unknown", "invalid_url"
GONE_STATUSES = (404, 410)
HOME_GONE = "home_gone"


def utcnow() -> dt.datetime:
    """Return the current time as naive UTC, like every timestamp in the cache tables.

    Returns
    -------
    datetime.datetime
        The current UTC time with no ``tzinfo``.
    """
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def credits_used_since(since: dt.datetime, session=None) -> float:
    """Firecrawl credits spent by every scrape run started at or after ``since`` (naive UTC).

    Read from ``scrape_runs``, which each run writes when it ends, so a caller that runs
    several scrapes can hold them all to one budget. A run started by someone else in the same
    window is counted too, so a budget built on this errs towards spending less.
    """
    if session is None:
        with get_session() as session:
            return credits_used_since(since, session)
    rows = session.query(ScrapeRun.credits_used).filter(ScrapeRun.started_at >= since).all()
    return float(sum(used or 0 for (used,) in rows))


def _git_sha() -> str | None:
    """Return the vdl-tools commit that is running.

    Git runs in this package's directory, so the answer does not depend on
    the directory the caller started in.

    Returns
    -------
    str or None
        The commit hash, or None when it cannot be read (not a checkout).
    """
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
            cwd=Path(__file__).resolve().parent,
        ).strip()
    except Exception:  # noqa: BLE001 - lineage only
        return None


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------


def attempt_result(result: ScrapeResult, verdict: str | None) -> str:
    """Classify one fetch attempt for ``last_attempt_result``.

    Parameters
    ----------
    result : ScrapeResult
        The attempt, as the client returned it.
    verdict : str or None
        The page's text verdict when it answered 2xx, else None.

    Returns
    -------
    str
        ``ok``, ``gone``, ``unknown`` or ``invalid_url``; the module
        docstring says what each means.
    """
    if result.ok:
        if verdict in mc.COMBINABLE_VERDICTS:
            return OK
        return GONE if verdict == "parked" else UNKNOWN
    if result.failure_reason == INVALID_URL:
        return INVALID
    if result.failure_reason == DEAD or result.status_code in GONE_STATUSES:
        return GONE
    return UNKNOWN


def has_good_text(row) -> bool:
    """Whether a row's text columns hold a good fetch.

    Parameters
    ----------
    row : WebPagesScrapedV2 or None
        A page row, or the home columns read for the cache lookup.

    Returns
    -------
    bool
        True when the row holds a fetch that passed the status gate (2xx)
        and the text gate (verdict ``ok`` or ``thin``).
    """
    return (
        row is not None
        and row.fetched_at is not None
        and row.text_quality in mc.COMBINABLE_VERDICTS
    )


def is_due(
    row,
    now: dt.datetime,
    max_age_days: float | None,
    retry_failed_after_days: float,
    max_errors: int,
) -> bool:
    """Whether a page should be fetched now.

    The module docstring lists the cases.

    Parameters
    ----------
    row : WebPagesScrapedV2 or None
        The page's row; None when it was never fetched.
    now : datetime.datetime
        The run's start, naive UTC.
    max_age_days : float or None
        Re-fetch good text older than this; None never re-fetches good text.
    retry_failed_after_days : float
        Days to wait before retrying a failed attempt.
    max_errors : int
        A row with no good text is retried each run while its
        ``num_errors`` is under this.

    Returns
    -------
    bool
        True when the page is due.
    """
    if row is None or row.refetch_requested_at is not None:
        return True
    if row.last_attempt_result == OK:
        if max_age_days is None:
            return False
        return row.fetched_at is None or row.fetched_at < now - dt.timedelta(days=max_age_days)
    if row.failure_reason == VENDOR_ERROR:
        return True
    if row.last_attempt_result == INVALID:
        return False
    if not has_good_text(row) and (row.num_errors or 0) < max_errors:
        return True
    return row.last_attempt_at is None or row.last_attempt_at < now - dt.timedelta(
        days=retry_failed_after_days
    )


def pick_subpages(
    home: ScrapeResult,
    max_per_subpath: int = MAX_PER_SUBPATH,
) -> list[tuple[str, str]]:
    """Pick the subpages to fetch for a fetched home page.

    Candidates are the links on the host the page was served from, so an org
    whose home page redirects to another host still gets its subpages, and
    the URLs are built on that host too.

    Parameters
    ----------
    home : ScrapeResult
        The fetched home page, with the links Firecrawl returned.
    max_per_subpath : int, default MAX_PER_SUBPATH
        The most pages kept under one path prefix, as in ``filter_links``.

    Returns
    -------
    list of tuple of (str, str)
        ``(subpath, url)`` for each pick, in ``filter_links``'s order, one
        per page key.
    """
    base = home.final_url or home.url
    candidates = same_site_paths(home.links, base)
    if not candidates:
        return []
    picks, seen = [], set()
    for path in filter_links(candidates, keep_paths=PATHS_TO_KEEP, max_per_subpath=max_per_subpath):
        subpath = path.strip("/")
        key_part = clean_website_path(subpath) if subpath else None
        if not key_part or key_part in seen:
            continue
        seen.add(key_part)
        picks.append((subpath, urljoin(base, "/" + subpath)))
    return picks


def page_key(home_key: str, subpath: str) -> str:
    """Build a subpage's cache key.

    Parameters
    ----------
    home_key : str
        The home page's key (``extract_website_name``).
    subpath : str
        The subpage's path, with or without slashes.

    Returns
    -------
    str
        ``home_key/cleaned_subpath``, the key the in-house cache uses.
    """
    return f"{home_key}/{clean_website_path(subpath)}"


# ---------------------------------------------------------------------------
# Fetch: no database
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Org:
    """One org's website, as this call names it.

    Attributes
    ----------
    home_url : str
        ``ensure_url_scheme`` of the caller's value.
    key : str
        ``extract_website_name`` of it: the ``cleaned_home_key``.
    """

    home_url: str
    key: str


@dataclass
class _OrgFetch:
    """What one run fetched for an org.

    Attributes
    ----------
    org : _Org
        The org.
    home : ScrapeResult
        The home page attempt.
    subpages : list of tuple of (str, ScrapeResult)
        ``(subpath, result)`` for each pick, in pick order.
    """

    org: _Org
    home: ScrapeResult
    subpages: list = field(default_factory=list)


async def _fetch_org(
    client: FirecrawlClient,
    org: _Org,
    *,
    had_good_home: bool,
    max_per_subpath: int,
    single_page_websites: Iterable[str],
) -> _OrgFetch:
    """Fetch an org's home page and, when it is worth it, its picks.

    A pick that ends in a vendor error is fetched once more before returning.

    Parameters
    ----------
    client : FirecrawlClient
        The run's client.
    org : _Org
        The org to fetch.
    had_good_home : bool
        Whether the org's stored home page already holds good text; an
        empty new home page then buys no subpages.
    max_per_subpath : int
        Passed to ``pick_subpages``.
    single_page_websites : iterable of str
        Hosts that get no subpages, on top of ``SINGLE_PAGE_WEBSITES``.

    Returns
    -------
    _OrgFetch
        The home page attempt and one attempt per pick.

    Raises
    ------
    RunStopped
        When any of the org's pages was cut off by a stop, so a half-fetched
        org is never written.
    """
    home = await client.scrape(org.home_url, home_url=org.home_url, page_type=mc.HOME_PAGE_TYPE)
    fetched = _OrgFetch(org, home)
    if not home.ok or check_is_single_page_websites(org.home_url, list(single_page_websites)):
        return fetched
    verdict = mc.page_text(home.markdown).verdict
    # A parked, walled or garbled home page makes the org that verdict whatever
    # its subpages say, so they are not paid for. An empty one (a splash page)
    # can still be carried by its subpages, unless the org already has a good
    # home page that this fetch will not replace.
    if not (verdict in mc.COMBINABLE_VERDICTS or (verdict == "empty" and not had_good_home)):
        return fetched
    picks = pick_subpages(home, max_per_subpath)
    results = await client.scrape_many(
        [url for _, url in picks],
        home_url=org.home_url,
        page_type=PAGE,
    )
    # One more try, in this run, for picks that ended in a vendor error (mostly
    # scrape timeouts, which the client does not retry). The org is due by its
    # home page alone, so a pick that fails here is otherwise not revisited
    # until the org's next refresh.
    again = [
        url for _, url in picks if getattr(results[url], "failure_reason", None) == VENDOR_ERROR
    ]
    if again:
        results.update(await client.scrape_many(again, home_url=org.home_url, page_type=PAGE))
    for subpath, url in picks:
        result = results[url]
        if isinstance(result, RunStopped):
            raise result
        fetched.subpages.append((subpath, result))
    return fetched


# ---------------------------------------------------------------------------
# Write: the last-known-good policy
# ---------------------------------------------------------------------------


def _keep_history(session, row: WebPagesScrapedV2) -> None:
    """Copy a row's current good text to the history table.

    The history holds one version per page: an older version is replaced.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        The run's session.
    row : WebPagesScrapedV2
        The page row whose text is about to be replaced.
    """
    session.query(WebPagesHistoryV2).filter(
        WebPagesHistoryV2.cleaned_key == row.cleaned_key
    ).delete(synchronize_session=False)
    session.add(
        WebPagesHistoryV2(
            cleaned_key=row.cleaned_key,
            fetched_at=row.fetched_at,
            run_id=row.run_id,
            extractor=row.extractor,
            markdown=row.markdown,
            parsed_html=row.parsed_html,
            text_quality=row.text_quality,
        )
    )


def _write_page(
    session,
    existing: WebPagesScrapedV2 | None,
    *,
    key: str,
    home_url: str,
    subpath: str,
    page_type: str,
    result: ScrapeResult,
    now: dt.datetime,
) -> tuple[WebPagesScrapedV2, bool]:
    """Apply one attempt to a page row under the last-known-good policy.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        The run's session.
    existing : WebPagesScrapedV2 or None
        The page's stored row; None creates one.
    key : str
        The page's cache key.
    home_url : str
        The org's home URL.
    subpath : str
        The page's path; ``/`` for the home page.
    page_type : str
        ``markdown_clean.HOME_PAGE_TYPE`` or ``PAGE``.
    result : ScrapeResult
        The attempt.
    now : datetime.datetime
        The attempt's time, naive UTC.

    Returns
    -------
    row : WebPagesScrapedV2
        The page row, added to the session when new.
    replaced : bool
        Whether the row's text columns now hold this attempt.
    """
    # Postgres text columns reject NUL; the in-house scraper replaces it the same way.
    markdown = (result.markdown or "").replace("\x00", "\ufffd")
    page = mc.page_text(markdown) if result.ok else None
    outcome = attempt_result(result, page.verdict if page else None)
    old_good = has_good_text(existing)
    row = existing
    if row is None:
        row = WebPagesScrapedV2(
            cleaned_key=key,
            home_url=home_url,
            subpath=subpath,
            page_type=page_type,
            num_errors=0,
            attempts_since_fetch=0,
        )
        session.add(row)
    replaces = outcome == OK or not old_good
    if replaces:
        if old_good and existing.markdown != markdown:
            _keep_history(session, existing)
        row.run_id = result.run_id
        row.source_url = result.source_url
        row.final_url = result.final_url
        row.final_host = result.final_host or None
        row.response_status_code = result.status_code
        row.markdown = markdown or None
        row.parsed_html = page.text if page else ""
        row.extractor = mc.EXTRACTOR if page else None
        row.text_quality = page.verdict if page else None
        row.proxy_used = result.proxy_used
        row.credits_used = result.credits_used
        row.content_type = result.content_type
        row.language = result.language
        row.scrape_id = result.scrape_id
        row.fetched_at = now if result.ok else None
        row.attempts_since_fetch = 0
    else:
        row.attempts_since_fetch = (row.attempts_since_fetch or 0) + 1
    row.failure_reason = result.failure_reason
    row.last_attempt_at = now
    row.last_attempt_result = outcome
    if outcome == OK:
        row.num_errors = 0
    elif result.failure_reason != VENDOR_ERROR:
        row.num_errors = (row.num_errors or 0) + 1
    if result.failure_reason != VENDOR_ERROR:
        row.refetch_requested_at = None  # answered; a vendor error leaves the request standing
    row.superseded_at = None
    return row, replaces


def _in_text(row: WebPagesScrapedV2) -> bool:
    """Whether a picked subpage's stored text belongs in the combined text.

    Parameters
    ----------
    row : WebPagesScrapedV2
        The subpage's row, after this run's attempt was applied.

    Returns
    -------
    bool
        True when the page is not gone and the row holds a 2xx fetch.
    """
    return (
        row.last_attempt_result != GONE
        and row.fetched_at is not None
        and mc.is_2xx(row.response_status_code)
    )


def _write_org(
    session,
    fetched: _OrgFetch,
    parsed: WebPagesParsedV2 | None,
    home_row: WebPagesScrapedV2 | None,
    *,
    now: dt.datetime,
) -> tuple[WebPagesParsedV2, WebPagesScrapedV2]:
    """Write one fetched org into its page rows and its org row.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        The run's session.
    fetched : _OrgFetch
        What this run fetched for the org.
    parsed : WebPagesParsedV2 or None
        The org's stored row; None creates one.
    home_row : WebPagesScrapedV2 or None
        The home page's stored row; None creates one.
    now : datetime.datetime
        The write's time, naive UTC.

    Returns
    -------
    parsed : WebPagesParsedV2
        The org row.
    home : WebPagesScrapedV2
        The home page row.
    """
    org, result = fetched.org, fetched.home
    home, home_replaced = _write_page(
        session,
        home_row,
        key=org.key,
        home_url=org.home_url,
        subpath="/",
        page_type=mc.HOME_PAGE_TYPE,
        result=result,
        now=now,
    )
    if parsed is None:
        parsed = WebPagesParsedV2(cleaned_home_key=org.key, home_url=org.home_url, num_errors=0)
        session.add(parsed)
    parsed.last_attempt_at = now
    parsed.last_attempt_result = home.last_attempt_result

    # An org can hold good text although its home page never did (a splash page
    # carried by its subpages). A 2xx home page that is a wall, parked or garbled
    # must not rebuild that text from itself.
    junk_over_text = (
        result.ok
        and home.text_quality in mc.JUNK_VERDICTS
        and bool(parsed.combined_text)
        and parsed.text_quality in mc.COMBINABLE_VERDICTS
    )
    if not (result.ok and home_replaced) or junk_over_text:
        # The home page gave nothing new to build on. Text the org already has stays.
        if result.failure_reason != VENDOR_ERROR:
            parsed.num_errors = (parsed.num_errors or 0) + 1
        if parsed.combined_text:
            if home.last_attempt_result == GONE:
                parsed.stale_reason = HOME_GONE
        else:
            parsed.text_quality = classify_text_quality(None, parsed.num_errors or 0)
        return parsed, home

    keys = {subpath: page_key(org.key, subpath) for subpath, _ in fetched.subpages}
    existing = {}
    if keys:
        existing = {
            r.cleaned_key: r
            for r in session.query(WebPagesScrapedV2).filter(
                WebPagesScrapedV2.cleaned_key.in_(list(keys.values()))
            )
        }
    rows = [home]
    for subpath, sub_result in fetched.subpages:
        row, _ = _write_page(
            session,
            existing.get(keys[subpath]),
            key=keys[subpath],
            home_url=org.home_url,
            subpath=subpath,
            page_type=PAGE,
            result=sub_result,
            now=now,
        )
        rows.append(row)

    # The home page is this run's 2xx fetch whatever its verdict: a parked or walled
    # home page has to reach combine_org, which makes the org that verdict.
    in_text = [home] + [r for r in rows[1:] if _in_text(r)]
    combined = mc.combine_org(
        org.home_url,
        [
            mc.StoredPage(r.subpath, r.page_type, r.response_status_code, r.markdown)
            for r in in_text
        ],
    )
    # Every row in the text carries the cleaner version the text was built with,
    # including rows kept from an earlier run.
    for row, page in zip(in_text, combined.pages, strict=True):
        row.parsed_html, row.text_quality, row.extractor = (
            page.text,
            page.verdict,
            combined.org.extractor,
        )

    previous_keys = set(parsed.source_keys or [])
    parsed.home_url = org.home_url
    parsed.run_id = result.run_id
    parsed.combined_text = combined.org.text or None
    parsed.source_keys = [org.key if sp == "/" else keys[sp] for sp in combined.org.subpaths]
    parsed.extractor = combined.org.extractor
    parsed.prompt_token_budget = mc.ORG_TOKEN_CAP
    parsed.text_quality = combined.org.verdict
    parsed.combined_at = now
    parsed.stale_reason = None
    parsed.num_errors = (
        0 if combined.org.verdict in mc.COMBINABLE_VERDICTS else (parsed.num_errors or 0) + 1
    )

    dropped = previous_keys - set(keys.values()) - {org.key}
    if dropped:
        session.query(WebPagesScrapedV2).filter(
            WebPagesScrapedV2.cleaned_key.in_(sorted(dropped))
        ).update({WebPagesScrapedV2.superseded_at: now}, synchronize_session=False)
    return parsed, home


def _write_org_ids(
    session,
    org_ids: Mapping[str, Iterable[tuple[str, str]]],
    sites: dict,
    now: dt.datetime,
) -> int:
    """Upsert ``org_site_keys`` for every id whose URL has a home page row.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        The run's session.
    org_ids : mapping of str to iterable of tuple of (str, str)
        A home URL to its ``(id_type, id_value)`` pairs, spelled by
        ``normalize_org_id`` before the write; ids it rejects are skipped
        and counted in a warning.
    sites : dict
        A home key to ``(source_url, final_host, run_id)``.
    now : datetime.datetime
        The time written to ``first_seen`` and ``last_seen``, naive UTC.

    Returns
    -------
    int
        The number of id-to-site links written.
    """
    wanted, rejected = {}, {}
    for url, pairs in org_ids.items():
        key = extract_website_name(url) if isinstance(url, str) else None
        if key not in sites:
            continue
        for id_type, id_value in pairs:
            normalized = normalize_org_id(id_type, id_value)
            if normalized is None:
                rejected[id_type] = rejected.get(id_type, 0) + 1
            else:
                wanted[(*normalized, key)] = sites[key]
    if rejected:
        logger.warning(
            "firecrawl: org ids not linked, not a valid id (normalize_org_id): %s",
            rejected,
        )
    for (id_type, id_value, key), (source_url, final_host, site_run_id) in wanted.items():
        row = session.get(OrgSiteKey, (id_type, id_value, key))
        if row is None:
            row = OrgSiteKey(
                id_type=id_type,
                id_value=id_value,
                cleaned_home_key=key,
                first_seen=now,
            )
            session.add(row)
        row.source_url = source_url
        row.final_host = final_host
        row.run_id = site_run_id  # the run that fetched the site, not the run that looked it up
        row.last_seen = now
    return len(wanted)


# ---------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------

# What the cache lookup reads from each home page row. The text columns are
# left in the database: a refresh covers tens of thousands of orgs.
_HOME_COLUMNS = (
    WebPagesScrapedV2.cleaned_key,
    WebPagesScrapedV2.last_attempt_result,
    WebPagesScrapedV2.last_attempt_at,
    WebPagesScrapedV2.fetched_at,
    WebPagesScrapedV2.failure_reason,
    WebPagesScrapedV2.text_quality,
    WebPagesScrapedV2.num_errors,
    WebPagesScrapedV2.source_url,
    WebPagesScrapedV2.final_host,
    WebPagesScrapedV2.home_url,
    WebPagesScrapedV2.run_id,
    WebPagesScrapedV2.refetch_requested_at,
)


def _chunks(keys: list[str]):
    """Split keys into lists short enough for one ``IN`` lookup.

    Parameters
    ----------
    keys : list of str
        The cache keys to look up.

    Yields
    ------
    list of str
        At most ``LOOKUP_CHUNK`` keys.
    """
    for i in range(0, len(keys), LOOKUP_CHUNK):
        yield keys[i : i + LOOKUP_CHUNK]


def _orgs(urls: Iterable[str]) -> list[_Org]:
    """Name one org per site, in the order the caller gave them.

    Parameters
    ----------
    urls : iterable of str
        Website URLs. Blank and non-string values are skipped; a URL whose
        key was already seen is dropped.

    Returns
    -------
    list of _Org
        The orgs, first spelling of each key kept.
    """
    orgs, seen = [], set()
    for url in urls:
        key = extract_website_name(url) if isinstance(url, str) else None
        if key and key not in seen:
            seen.add(key)
            orgs.append(_Org(ensure_url_scheme(url.strip()), key))
    return orgs


def _frame_row(org: _Org, parsed: dict | None, failure_reason: str | None) -> dict:
    """Build one row of the returned frame.

    Parameters
    ----------
    org : _Org
        The org, as this call names it.
    parsed : dict or None
        The org row's ``to_dict()``; None when the org has no row.
    failure_reason : str or None
        The home page's ``failure_reason``.

    Returns
    -------
    dict
        The org row's columns with this call's ``home_url``, the home
        page's ``failure_reason``, and ``combined_text`` set to None unless
        the verdict is ``ok`` or ``thin``.
    """
    row = dict(parsed) if parsed is not None else {"cleaned_home_key": org.key}
    row["home_url"] = org.home_url  # this call's spelling: callers join failures back on it
    if row.get("text_quality") not in mc.COMBINABLE_VERDICTS:
        row["combined_text"] = (
            None  # nothing a summarizer should read; the stored row keeps the text
        )
    row["failure_reason"] = failure_reason
    return row


def _site(home) -> tuple:
    """Return what ``org_site_keys`` records about a fetched site.

    Parameters
    ----------
    home : WebPagesScrapedV2
        The home page row, or the home columns read for the cache lookup.

    Returns
    -------
    tuple
        ``(source_url, final_host, run_id)``.
    """
    return (home.source_url or home.home_url, home.final_host, home.run_id)


async def scrape_websites_firecrawl_async(
    urls: Iterable[str],
    *,
    credit_ceiling: float | None = None,
    session=None,
    client: FirecrawlClient | None = None,
    max_age_days: float | None = None,
    retry_failed_after_days: float = RETRY_FAILED_AFTER_DAYS,
    max_errors: int = MAX_ERRORS,
    max_per_subpath: int = MAX_PER_SUBPATH,
    single_page_websites: Iterable[str] = (),
    n_per_commit: int = N_PER_COMMIT,
    org_ids: Mapping[str, Iterable[tuple[str, str]]] | None = None,
    dry_run: bool = False,
    credits_per_org: float = CREDITS_PER_ORG,
    clock: Callable[[], dt.datetime] = utcnow,
) -> pd.DataFrame | DryRunReport:
    """Scrape each org's website through Firecrawl into the v2 tables.

    The module docstring gives the rules. ``scrape_websites_firecrawl`` is
    the synchronous form.

    Parameters
    ----------
    urls : iterable of str
        Home URLs. Blanks are dropped and a URL repeated under one cache
        key is taken once.
    credit_ceiling : float, optional
        Credits this run may spend. Required unless ``dry_run``.
    session : sqlalchemy.orm.Session, optional
        A session to use; by default one is opened.
    client : FirecrawlClient, optional
        For the tests; by default one is built from ``[scraping_vendors]``.
    max_age_days : float, optional
        Re-fetch good text older than this; by default good text is never
        re-fetched.
    retry_failed_after_days : float, default RETRY_FAILED_AFTER_DAYS
        Days to wait before retrying a failed home page.
    max_errors : int, default MAX_ERRORS
        A home page with no good text is retried each run while its
        ``num_errors`` is under this.
    max_per_subpath : int, default MAX_PER_SUBPATH
        The most subpages kept under one path prefix.
    single_page_websites : iterable of str, default ()
        Hosts that get no subpages, on top of ``SINGLE_PAGE_WEBSITES``.
    n_per_commit : int, default N_PER_COMMIT
        Orgs written per commit.
    org_ids : mapping of str to iterable of tuple of (str, str), optional
        A home URL, as given in ``urls``, to its ``(id_type, id_value)``
        pairs for ``org_site_keys``, ids spelled by ``normalize_org_id``.
    dry_run : bool, default False
        Report what is due and what it would cost; fetch and write nothing.
    credits_per_org : float, default CREDITS_PER_ORG
        The estimate a dry run multiplies the due orgs by.
    clock : callable, default utcnow
        Returns the current naive UTC time; for the tests.

    Returns
    -------
    pandas.DataFrame or DryRunReport
        One row per org with ``home_url`` and ``combined_text`` (null when
        the org has no summarizable text) plus the verdict and attempt
        columns and ``final_host``; or, on a dry run, the report.

    Raises
    ------
    ValueError
        When ``credit_ceiling`` is missing or not positive and ``dry_run``
        is False.
    """
    orgs = _orgs(urls)
    if not dry_run and not (credit_ceiling and credit_ceiling > 0):
        raise ValueError(
            "scrape_websites_firecrawl needs a credit_ceiling: run it with dry_run=True for an "
            "estimate first. Without one a run stops only when the account is out of credits."
        )

    with get_session(session=session) as session:
        keys = [o.key for o in orgs]
        homes = {}
        for chunk in _chunks(keys):
            for row in session.query(*_HOME_COLUMNS).filter(
                WebPagesScrapedV2.cleaned_key.in_(chunk)
            ):
                homes[row.cleaned_key] = row
        start = clock()
        has_org_row = set()
        for chunk in _chunks(keys):
            has_org_row.update(
                k
                for (k,) in session.query(WebPagesParsedV2.cleaned_home_key).filter(
                    WebPagesParsedV2.cleaned_home_key.in_(chunk)
                )
            )
        due = [
            o
            for o in orgs
            if o.key not in has_org_row
            or is_due(homes.get(o.key), start, max_age_days, retry_failed_after_days, max_errors)
        ]
        logger.info(
            "firecrawl: %s orgs, %s served from the cache, %s to fetch",
            len(orgs),
            len(orgs) - len(due),
            len(due),
        )

        if dry_run:
            client = client or FirecrawlClient.from_config(credit_ceiling=credit_ceiling)
            report = await client.dry_run(
                [o.home_url for o in due],
                credits_per_miss=credits_per_org,
            )
            n_cached = len(orgs) - len(due)
            return replace(report, n_urls=report.n_urls + n_cached, n_cached=n_cached)

        # The frame, before anything is fetched: what the cache holds for every
        # org. A fetched org's row replaces its entry; an org cut off by a stop
        # keeps it, which is its last known good text.
        by_key = {o.key: o for o in orgs}
        frame = {o.key: _frame_row(o, None, None) for o in orgs}
        for chunk in _chunks(sorted(has_org_row)):
            for row in session.query(WebPagesParsedV2).filter(
                WebPagesParsedV2.cleaned_home_key.in_(chunk)
            ):
                home = homes.get(row.cleaned_home_key)
                frame[row.cleaned_home_key] = _frame_row(
                    by_key[row.cleaned_home_key],
                    row.to_dict(),
                    home.failure_reason if home is not None else None,
                )
            session.expunge_all()
        sites = {key: _site(home) for key, home in homes.items()}
        had_good_home = {key for key, home in homes.items() if has_good_text(home)}

        if due:
            run_id = client.run_id if client is not None else None
            if not run_id or session.get(ScrapeRun, run_id) is not None:
                # no id, or the client's id belongs to an earlier run
                run_id = f"fc-{start:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
            if client is None:
                client = FirecrawlClient.from_config(credit_ceiling=credit_ceiling, run_id=run_id)
            else:
                client.run_id = client.stats.run_id = run_id
                client.credit_ceiling = client.credit_ceiling or credit_ceiling
            session.add(
                ScrapeRun(
                    run_id=run_id,
                    started_at=start,
                    git_sha=_git_sha(),
                    extractor_version=mc.EXTRACTOR,
                    request_profile=client.request_profile,
                    plan_concurrency=client.limits.concurrency,
                    plan_rpm=int(client.limits.rpm) if client.limits.rpm else None,
                    credit_ceiling=client.credit_ceiling,
                )
            )
            session.commit()
            try:
                await _run(
                    session,
                    client,
                    due,
                    frame,
                    sites,
                    had_good_home,
                    n_per_commit=n_per_commit,
                    clock=clock,
                    max_per_subpath=max_per_subpath,
                    single_page_websites=single_page_websites,
                )
            except Exception:
                session.rollback()  # or the run row below cannot be read, and its error hides this one
                raise
            finally:
                run = session.get(ScrapeRun, run_id)
                run.ended_at = clock()
                run.credits_before = client.remaining_credits(client.stats.balance_before)
                run.credits_after = client.remaining_credits(client.stats.balance_after)
                run.credits_used = client.stats.credits_used
                run.stop_reason = client.stats.stop_reason
                session.commit()
            logger.info(
                "firecrawl: run %s used %g credits over %s pages%s",
                run_id,
                client.stats.credits_used,
                client.stats.n_pages,
                f"; stopped: {client.stats.stop_reason}" if client.stats.stop_reason else "",
            )

        if org_ids:
            n_ids = _write_org_ids(session, org_ids, sites, clock())
            session.commit()
            logger.info("firecrawl: %s org ids linked to their sites", n_ids)
        # Where each home page ended up, for callers that ask who owns the site (D18).
        return pd.DataFrame(
            [{**frame[o.key], "final_host": sites[o.key][1] if o.key in sites else None} for o in orgs]
        )


async def _run(
    session,
    client: FirecrawlClient,
    due: list[_Org],
    frame: dict,
    sites: dict,
    had_good_home: set,
    *,
    n_per_commit: int,
    clock,
    max_per_subpath: int,
    single_page_websites,
) -> None:
    """Fetch the due orgs, a bounded number at a time, and write each as it lands.

    Rows are read when an org is written and dropped from the session at each
    commit, so memory holds one batch whatever the size of the run.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        The run's session.
    client : FirecrawlClient
        The run's client.
    due : list of _Org
        The orgs to fetch.
    frame : dict
        A home key to its row of the returned frame; updated in place.
    sites : dict
        A home key to ``(source_url, final_host, run_id)``; updated in place.
    had_good_home : set of str
        Home keys whose stored home page holds good text.
    n_per_commit : int
        Orgs written per commit.
    clock : callable
        Returns the current naive UTC time.
    max_per_subpath : int
        The most subpages kept under one path prefix.
    single_page_websites : iterable of str
        Hosts that get no subpages, on top of ``SINGLE_PAGE_WEBSITES``.
    """
    in_flight = asyncio.Semaphore(max(1, client.limits.concurrency))

    async def one(org: _Org):
        """Fetch one org; return the fetch, or the stop or error that ended it."""
        async with in_flight:
            try:
                return await _fetch_org(
                    client,
                    org,
                    had_good_home=org.key in had_good_home,
                    max_per_subpath=max_per_subpath,
                    single_page_websites=single_page_websites,
                )
            except RunStopped as stop:
                return stop
            except Exception as exc:  # noqa: BLE001 - one org must not end the run
                logger.exception("firecrawl: %s failed", org.home_url)
                return exc

    async with client:
        written = 0
        tasks = [asyncio.ensure_future(one(o)) for o in due]
        try:
            for next_done in asyncio.as_completed(tasks):
                fetched = await next_done
                if not isinstance(fetched, _OrgFetch):
                    continue  # cut off by a stop, or failed: nothing is written and the org stays due
                org = fetched.org
                parsed, home = _write_org(
                    session,
                    fetched,
                    session.get(WebPagesParsedV2, org.key),
                    session.get(WebPagesScrapedV2, org.key),
                    now=clock(),
                )
                frame[org.key] = _frame_row(org, parsed.to_dict(), home.failure_reason)
                sites[org.key] = _site(home)
                written += 1
                if written % n_per_commit == 0:
                    session.commit()
                    session.expunge_all()
            session.commit()
            session.expunge_all()
        finally:
            for task in tasks:
                task.cancel()  # a write error must not leave fetches spending credits


def scrape_websites_firecrawl(urls: Iterable[str], **kwargs) -> pd.DataFrame | DryRunReport:
    """Run ``scrape_websites_firecrawl_async`` for synchronous callers.

    Inside a running event loop (a notebook), await the async form instead.

    Parameters
    ----------
    urls : iterable of str
        Home URLs. Blanks are dropped and a URL repeated under one cache
        key is taken once.
    **kwargs
        Keyword-only, passed to ``scrape_websites_firecrawl_async``:

        credit_ceiling : float, optional
            Credits this run may spend. Required unless ``dry_run``.
        session : sqlalchemy.orm.Session, optional
            A session to use; by default one is opened.
        client : FirecrawlClient, optional
            For the tests; by default one is built from ``[scraping_vendors]``.
        max_age_days : float, optional
            Re-fetch good text older than this; by default good text is never
            re-fetched.
        retry_failed_after_days : float, default RETRY_FAILED_AFTER_DAYS
            Days to wait before retrying a failed home page.
        max_errors : int, default MAX_ERRORS
            A home page with no good text is retried each run while its
            ``num_errors`` is under this.
        max_per_subpath : int, default MAX_PER_SUBPATH
            The most subpages kept under one path prefix.
        single_page_websites : iterable of str, default ()
            Hosts that get no subpages, on top of ``SINGLE_PAGE_WEBSITES``.
        n_per_commit : int, default N_PER_COMMIT
            Orgs written per commit.
        org_ids : mapping of str to iterable of tuple of (str, str), optional
            A home URL, as given in ``urls``, to its ``(id_type, id_value)``
            pairs for ``org_site_keys``, ids spelled by ``normalize_org_id``.
        dry_run : bool, default False
            Report what is due and what it would cost; fetch and write nothing.
        credits_per_org : float, default CREDITS_PER_ORG
            The estimate a dry run multiplies the due orgs by.
        clock : callable, default utcnow
            Returns the current naive UTC time; for the tests.

    Returns
    -------
    pandas.DataFrame or DryRunReport
        One row per org with ``home_url`` and ``combined_text`` (null when
        the org has no summarizable text) plus the verdict and attempt
        columns and ``final_host``; or, on a dry run, the report.

    Raises
    ------
    ValueError
        When ``credit_ceiling`` is missing or not positive and ``dry_run``
        is False.
    """
    return asyncio.run(scrape_websites_firecrawl_async(urls, **kwargs))


# ---------------------------------------------------------------------------
# Reading the pages back
# ---------------------------------------------------------------------------

# ``scrape_websites_psql(return_combined_res=False)``'s columns, then lineage.
PAGE_COLUMNS = (
    "type",
    "source",
    "subpath",
    "text",
    "response_status_code",
    "raw_html",
    "cleaned_key",
    "cleaned_home_key",
    "page_status",
    "text_quality",
    "fetched_at",
    "last_attempt_result",
    "run_id",
)
PREFIX_CHUNK = 200  # orgs per prefix lookup: one LIKE each

# ``page_status``: a page row has text or not; an org with no page row to
# return gets one placeholder row saying which.
PAGE_OK = "ok"  # a page row holding good text
PAGE_NO_TEXT = "no_text"  # a page row that never held good text
NO_PAGES = "no_pages"  # the org was scraped; nothing to return (text_quality says why)
NOT_SCRAPED = "not_scraped"  # no org row and no page row: scrape it first


def _page_row(org: _Org, row: WebPagesScrapedV2) -> dict:
    """Build one page row of the per-page frame.

    Parameters
    ----------
    org : _Org
        The org, as this call names it.
    row : WebPagesScrapedV2
        One of its page rows.

    Returns
    -------
    dict
        The ``PAGE_COLUMNS``. ``text`` is the stored cleaned text when the
        row holds a good fetch (``page_status`` ``ok``) and None otherwise
        (``no_text``); ``raw_html`` is always empty, since Firecrawl pages
        keep markdown, not HTML.
    """
    good = has_good_text(row)
    return {
        "type": row.page_type,
        "source": org.home_url,  # this call's spelling, as in the combined frame
        "subpath": row.subpath,
        "text": row.parsed_html if good else None,
        "response_status_code": row.response_status_code,
        "raw_html": "",
        "cleaned_key": row.cleaned_key,
        "cleaned_home_key": org.key,
        "page_status": PAGE_OK if good else PAGE_NO_TEXT,
        "text_quality": row.text_quality,
        "fetched_at": row.fetched_at,
        "last_attempt_result": row.last_attempt_result,
        "run_id": row.run_id,
    }


def _placeholder_row(org: _Org, parsed) -> dict:
    """Build the one row an org with no page row to return gets.

    Parameters
    ----------
    org : _Org
        The org, as this call names it.
    parsed : row or None
        The org row's columns; None when the org has no org row.

    Returns
    -------
    dict
        The ``PAGE_COLUMNS`` with no page and no text. ``page_status`` is
        ``not_scraped`` without an org row and ``no_pages`` with one, whose
        ``text_quality``, ``last_attempt_result`` and ``run_id`` it carries.
    """
    return {
        "type": None,
        "source": org.home_url,
        "subpath": None,
        "text": None,
        "response_status_code": None,
        "raw_html": "",
        "cleaned_key": None,
        "cleaned_home_key": org.key,
        "page_status": NOT_SCRAPED if parsed is None else NO_PAGES,
        "text_quality": parsed.text_quality if parsed is not None else None,
        "fetched_at": None,
        "last_attempt_result": parsed.last_attempt_result if parsed is not None else None,
        "run_id": parsed.run_id if parsed is not None else None,
    }


def _org_rows(session, orgs: list[_Org]) -> dict:
    """Read the org row columns the per-page frame needs.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        A session on the v2 tables.
    orgs : list of _Org
        The orgs to read.

    Returns
    -------
    dict
        ``cleaned_home_key`` to a row of ``source_keys``, ``text_quality``,
        ``last_attempt_result`` and ``run_id``; orgs without an org row are
        left out.
    """
    out = {}
    for chunk in _chunks([o.key for o in orgs]):
        for row in session.query(
            WebPagesParsedV2.cleaned_home_key,
            WebPagesParsedV2.source_keys,
            WebPagesParsedV2.text_quality,
            WebPagesParsedV2.last_attempt_result,
            WebPagesParsedV2.run_id,
        ).filter(WebPagesParsedV2.cleaned_home_key.in_(chunk)):
            out[row.cleaned_home_key] = row
    return out


def _combined_pages(session, orgs: list[_Org], parsed: dict) -> dict:
    """Return the pages in each org's combined text, in ``source_keys`` order.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        A session on the v2 tables.
    orgs : list of _Org
        The orgs to read.
    parsed : dict
        ``_org_rows`` of the orgs.

    Returns
    -------
    dict
        ``cleaned_home_key`` to its page rows. Orgs with no org row, or
        whose combined verdict is not ``ok`` or ``thin`` (the orgs whose
        ``combined_text`` the scrape returns as null), are left out.
    """
    wanted = {
        key: list(row.source_keys or [])
        for key, row in parsed.items()
        if row.text_quality in mc.COMBINABLE_VERDICTS
    }
    pages = {}
    for chunk in _chunks([k for keys in wanted.values() for k in keys]):
        for row in session.query(WebPagesScrapedV2).filter(
            WebPagesScrapedV2.cleaned_key.in_(chunk)
        ):
            pages[row.cleaned_key] = row
    return {
        org.key: [pages[k] for k in wanted[org.key] if k in pages]
        for org in orgs
        if org.key in wanted
    }


def _all_pages(session, orgs: list[_Org]) -> dict:
    """Return every page row stored under each org's key, home page first.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        A session on the v2 tables.
    orgs : list of _Org
        The orgs to read.

    Returns
    -------
    dict
        ``cleaned_home_key`` to the home row and every ``key/...`` row,
        superseded pages and pages without good text included; the rest
        sorted by key. Orgs with no page row are left out.
    """
    out = {}
    for i in range(0, len(orgs), PREFIX_CHUNK):
        chunk = orgs[i : i + PREFIX_CHUNK]
        clauses = [WebPagesScrapedV2.cleaned_key.in_([o.key for o in chunk])]
        clauses += [WebPagesScrapedV2.cleaned_key.like(f"{o.key}/%") for o in chunk]
        rows = session.query(WebPagesScrapedV2).filter(or_(*clauses)).all()
        for org in chunk:
            # LIKE treats "_" as a wildcard; keep only the org's own keys.
            mine = [
                r
                for r in rows
                if r.cleaned_key == org.key or r.cleaned_key.startswith(org.key + "/")
            ]
            if mine:
                mine.sort(key=lambda r: (r.cleaned_key != org.key, r.cleaned_key))
                out[org.key] = mine
    return out


def read_firecrawl_pages(
    urls: Iterable[str],
    *,
    session=None,
    only_combined: bool = True,
) -> pd.DataFrame:
    """Read the stored Firecrawl pages for some websites, one row per page.

    The per-page counterpart of the frame ``scrape_websites_firecrawl``
    returns, in the shape of ``scrape_websites_psql(return_combined_res=False)``,
    so ``summarize_scraped_df(..., is_combined=False)`` reads it (it skips
    rows without text). It reads the v2 tables only: nothing is fetched and
    no credits are spent.

    Every site asked for appears. One with no page row to return gets a
    single placeholder row, ``text`` null, whose ``page_status`` says why:
    ``not_scraped`` when the tables know nothing of it (scrape it first), or
    ``no_pages`` when it was scraped and has nothing usable (its
    ``text_quality`` says what was found, e.g. ``parked``).

    Parameters
    ----------
    urls : iterable of str
        Website URLs, keyed as ``scrape_websites_firecrawl`` keys them.
        Blank and non-string values are skipped; repeats of a site are
        dropped.
    session : sqlalchemy.orm.Session, optional
        A session on the v2 tables; one is opened from the config when None.
    only_combined : bool, default True
        True returns the pages in each org's combined text, in
        ``source_keys`` order; an org whose combined text the scrape would
        return as null gets a ``no_pages`` row. False returns every page row
        stored under the org's key, including pages no longer picked
        (``superseded_at`` set) and pages that never held good text
        (``page_status`` ``no_text``).

    Returns
    -------
    pandas.DataFrame
        ``PAGE_COLUMNS``: ``type``, ``source`` (this call's URL), ``subpath``,
        ``text``, ``response_status_code``, ``raw_html`` (always empty) and
        ``cleaned_key``, as ``scrape_websites_psql`` returns them, then
        ``cleaned_home_key``, ``page_status`` (``ok``, ``no_text``,
        ``no_pages`` or ``not_scraped``), ``text_quality``, ``fetched_at``,
        ``last_attempt_result`` and ``run_id``. Orgs come in the order given.

    Notes
    -----
    ``text`` is the page's last good text: a page whose latest attempt
    failed keeps the text of the fetch before it (``fetched_at`` says when).
    It is the page as stored, before the cross-page line dedupe and token
    cap that ``combined_text`` went through, so the pages of an org add up
    to more than its combined text.
    """
    orgs = _orgs(urls)
    with get_session(session=session) as session:
        parsed = _org_rows(session, orgs)
        pages = (
            _combined_pages(session, orgs, parsed) if only_combined else _all_pages(session, orgs)
        )
        rows = []
        for org in orgs:
            found = pages.get(org.key)
            if found:
                rows += [_page_row(org, row) for row in found]
            else:
                rows.append(_placeholder_row(org, parsed.get(org.key)))
    frame = pd.DataFrame(rows, columns=list(PAGE_COLUMNS))
    n_missing = int((frame["page_status"] == NOT_SCRAPED).sum())
    if n_missing:
        logger.warning(
            "read_firecrawl_pages: %s of %s sites were never scraped (page_status=not_scraped)",
            n_missing,
            len(orgs),
        )
    return frame


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------


def main(argv=None) -> int:
    """Run the pipeline from the command line.

    Parameters
    ----------
    argv : list of str, optional
        The arguments; by default ``sys.argv[1:]``.

    Returns
    -------
    int
        The exit code, 0.
    """
    parser = argparse.ArgumentParser(
        description="Scrape home URLs through Firecrawl into the v2 tables."
    )
    parser.add_argument("--urls", required=True, help="a text file (one URL per line) or a parquet")
    parser.add_argument("--column", default="home_url", help="URL column when --urls is a parquet")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="report what is due and what it would cost; fetch nothing",
    )
    parser.add_argument(
        "--credit-ceiling",
        type=float,
        default=None,
        help="required unless --dry-run",
    )
    parser.add_argument(
        "--max-age-days",
        type=float,
        default=None,
        help="refetch text older than this",
    )
    parser.add_argument("--retry-failed-after-days", type=float, default=RETRY_FAILED_AFTER_DAYS)
    parser.add_argument("--max-errors", type=int, default=MAX_ERRORS)
    args = parser.parse_args(argv)

    urls = _read_urls(args.urls, args.column)
    if args.limit:
        urls = urls[: args.limit]
    out = scrape_websites_firecrawl(
        urls,
        credit_ceiling=args.credit_ceiling,
        dry_run=args.dry_run,
        max_age_days=args.max_age_days,
        retry_failed_after_days=args.retry_failed_after_days,
        max_errors=args.max_errors,
    )
    if args.dry_run:
        print(out.summary())
    else:
        print(out["text_quality"].value_counts(dropna=False).to_string())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
