"""
The website text an activity extraction reads
=============================================

Builds one text per website from pages that are already stored. It never scrapes. The pages come from:

- the shared page cache (the ``web_pages_scraped`` table; for a site with nothing there, ``web_pages_parsed``);
- the shared overlay file: pages recovered later by re-scrapes, the Internet Archive or a browser.

The text is part of the prompt cache's key, so a change to these rules means paying for the extraction
again. Moved from oneearth/activity_extraction (scraped_text.py, cap_pages), which built the text of every
extraction so far; it gives the same text. ``extraction.load_website_texts`` is a different reader: it
scrapes what is missing and doesn't know the overlay.
"""

import pandas as pd

from vdl_tools.scrape_enrich.url_keys import extract_website_name
from vdl_tools.shared_tools.tools.text_cleaning import clean_scraped_text
from vdl_tools.shared_tools.web_summarization.make_page_text import make_group_text

OVERLAY_URI = "s3://shared-data-new/website_text/overlay.parquet"

# Longest page, and longest site, in characters. The page limit keeps one huge page from crowding out the rest
MAX_PAGE_CHARS = 40_000
MAX_SITE_CHARS = 300_000

# Pages shorter than this hold nothing useful
MIN_PAGE_CHARS = 50

# A blocked or failed fetch can be stored as an ordinary page. A short page with one of these is left out;
# the length limit keeps real pages that happen to mention them.
MAX_ERROR_PAGE_CHARS = 600
ERROR_PAGE_MARKERS = (
    "access to this page is forbidden", "403 - forbidden", "403 forbidden", "404 - not found", "404 not found",
    "page not found", "access denied", "attention required", "checking your browser",
    "enable javascript to continue", "service temporarily unavailable", "internal server error",
    "site is temporarily down",
)

# Two pages of a site whose first characters are the same count as one page
SAME_PAGE_CHARS = 2000

# Hosts per database query
QUERY_SIZE = 250


def is_usable(text: str) -> bool:
    """Whether a stored page is long enough, and not an error page."""
    if len(text) < MIN_PAGE_CHARS:
        return False
    is_short = len(text) <= MAX_ERROR_PAGE_CHARS
    return not (is_short and any(marker in text.lower() for marker in ERROR_PAGE_MARKERS))


def other_spelling(key: str) -> str:
    """The same key with "www." added, or taken off."""
    return key[4:] if key.startswith("www.") else f"www.{key}"


def site_keys(website: str) -> list[str]:
    """
    The cache keys a website's pages can be under: the address and its host, each with and without "www.".

    A site's pages are often split between the two spellings.
    """
    key = (extract_website_name(website) or "").lower()
    if not key:
        return []
    host = key.split("_")[0]
    return list(dict.fromkeys([key, other_spelling(key), host, other_spelling(host)]))


def read_stored_pages(keys: set[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Read the stored pages of these site keys from the database.

    Returns:
        pages: one row per page, with page_key (lowercase), home_url, subpath, text and stored_at.
        sites: one row per site, with site_key (lowercase), home_url and text.
    """
    # imported here because the database module needs config.ini, which the test runner doesn't have
    from sqlalchemy import func, or_

    from vdl_tools.shared_tools.database_cache.database_models import WebPagesParsed, WebPagesScraped
    from vdl_tools.shared_tools.database_cache.database_utils import get_session

    page_columns = (func.lower(WebPagesScraped.cleaned_key), WebPagesScraped.home_url, WebPagesScraped.subpath,
                    WebPagesScraped.parsed_html, WebPagesScraped.date_added)
    site_columns = (func.lower(WebPagesParsed.cleaned_home_key), WebPagesParsed.home_url,
                    WebPagesParsed.combined_text)
    page_rows, site_rows = [], []
    with get_session() as session:
        # every key of a site starts with its host, so searching for the hosts finds them all
        hosts = sorted({key.split("_")[0] for key in keys})
        for start in range(0, len(hosts), QUERY_SIZE):
            starts_with_host = [WebPagesScraped.cleaned_key.like(host + "%")
                                for host in hosts[start:start + QUERY_SIZE]]
            page_rows += session.query(*page_columns).filter(or_(*starts_with_host)).all()

        # that search is for lowercase keys only, to use the table's index. A few keys are stored with capitals
        with_capitals = session.query(WebPagesScraped.cleaned_key).filter(
            WebPagesScraped.cleaned_key != func.lower(WebPagesScraped.cleaned_key)).all()
        wanted = [key for (key,) in with_capitals if owning_key(key.lower(), keys)]
        if wanted:
            page_rows += session.query(*page_columns).filter(WebPagesScraped.cleaned_key.in_(wanted)).all()

        all_keys = sorted(keys)
        for start in range(0, len(all_keys), QUERY_SIZE):
            batch = all_keys[start:start + QUERY_SIZE]
            site_rows += session.query(*site_columns).filter(WebPagesParsed.cleaned_home_key.in_(batch)).all()

    pages = pd.DataFrame([tuple(row) for row in page_rows],
                         columns=["page_key", "home_url", "subpath", "text", "stored_at"])
    sites = pd.DataFrame([tuple(row) for row in site_rows], columns=["site_key", "home_url", "text"])
    return pages, sites.drop_duplicates("site_key", keep="last")


def owning_key(page_key: str, keys: set[str]) -> str | None:
    """
    The site key a page belongs to: the shortest one that is the page's key, or its start up to a "/" or "_".

    A plain "starts with" would give example.community's pages to example.com.
    """
    for i, character in enumerate(page_key):
        if character in "/_" and page_key[:i] in keys:
            return page_key[:i]
    return page_key if page_key in keys else None


def stored_pages(website: str, pages_of: dict[str, list], sites: dict[str, dict]) -> list[dict]:
    """
    One website's usable pages from the page cache, in a fixed order.

    Parameters:
        website: The address.
        pages_of: site key -> its rows of read_stored_pages' pages.
        sites: site key -> its row of read_stored_pages' sites.

    Returns:
        list of {"source", "subpath", "text"}.
    """
    keys = site_keys(website)

    # the same page can be stored with and without "www."; keep the longer copy
    best = {}
    for key in keys:
        for page in pages_of.get(key, []):
            text = clean_scraped_text(page.text or "")
            page_id = page.page_key.removeprefix("www.")
            if is_usable(text) and (page_id not in best or len(text) > len(best[page_id]["text"])):
                best[page_id] = {"source": page.home_url or website, "subpath": page.subpath or "/", "text": text,
                                 "stored_at": page.stored_at}

    # the order decides which copy of a repeated text is kept, and with it the text's own cache key:
    # the website's own pages first, then the oldest stored (no date: last), then by key
    own_id = keys[0].removeprefix("www.") if keys else ""

    def page_order(page_id: str) -> tuple:
        stored_at = best[page_id]["stored_at"]
        no_date = pd.isna(stored_at)
        return not page_id.startswith(own_id), no_date, 0 if no_date else stored_at, page_id

    # some sites show the same text at every address
    pages, seen = [], set()
    for page_id in sorted(best, key=page_order):
        page = best[page_id]
        if page["text"][:SAME_PAGE_CHARS] not in seen:
            seen.add(page["text"][:SAME_PAGE_CHARS])
            pages.append({name: page[name] for name in ("source", "subpath", "text")})
    if pages:
        return pages

    # nothing page by page: the whole site's text, stored as one
    for key in keys:
        text = clean_scraped_text(sites[key]["text"] or "") if key in sites else ""
        if is_usable(text):
            return [{"source": sites[key]["home_url"] or website, "subpath": "/", "text": text}]
    return []


def read_overlay(overlay_uri: str) -> dict[str, list[dict]]:
    """The recovered pages, as site key -> list of {"source", "subpath", "text"}."""
    overlay = pd.read_parquet(overlay_uri, columns=["url", "subpath", "text"])
    overlay = overlay[overlay["text"].fillna("").str.strip() != ""]
    pages_of = {}
    for url, rows in overlay.groupby("url"):
        if key := extract_website_name(str(url)):
            pages_of.setdefault(key.lower(), []).extend(
                {"source": str(url), "subpath": row.subpath, "text": row.text} for row in rows.itertuples())
    return pages_of


def cut_to_size(pages: list[dict]) -> list[dict]:
    """Cut each page to MAX_PAGE_CHARS, and keep pages from the first until the site reaches MAX_SITE_CHARS."""
    kept, n_chars = [], 0
    for page in pages:
        text = page["text"][:MAX_PAGE_CHARS]
        if n_chars + len(text) > MAX_SITE_CHARS:
            break
        kept.append({**page, "text": text})
        n_chars += len(text)
    return kept


def stored_website_texts(websites: list[str], prompt_text: str, overlay_uri: str = OVERLAY_URI) -> dict[str, str]:
    """
    The text of each website from stored pages.

    Parameters:
        websites: Addresses. Blank ones are skipped.
        prompt_text: The extraction's instructions, which leave less room for the pages.
        overlay_uri: The file of recovered pages. The run stops if it can't be read: texts without it are thinner.

    Returns:
        dict of website -> text, for the websites with any usable text.
    """
    websites = [website for website in dict.fromkeys(websites) if isinstance(website, str) and website.strip()]
    if not websites:
        return {}
    overlay = read_overlay(overlay_uri)
    keys = {key for website in websites for key in site_keys(website)}
    pages, sites = read_stored_pages(keys)
    pages["site_key"] = [owning_key(page_key, keys) for page_key in pages["page_key"]]
    pages_of = {key: list(rows.itertuples()) for key, rows in pages.groupby("site_key")}
    sites = sites.set_index("site_key").to_dict("index")

    texts = {}
    for website in websites:
        site_pages = stored_pages(website, pages_of, sites)
        # add the recovered pages whose text isn't there yet
        recovered = next((overlay[key] for key in site_keys(website) if key in overlay), [])
        have = {page["text"][:SAME_PAGE_CHARS] for page in site_pages}
        site_pages = site_pages + [page for page in recovered if page["text"][:SAME_PAGE_CHARS] not in have]
        text = make_group_text(prompt_text, cut_to_size(site_pages)) if site_pages else None
        if text:
            texts[website] = text
    return texts
