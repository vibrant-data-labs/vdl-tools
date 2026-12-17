import datetime as dt
import os
import numpy as np
import pandas as pd

# The Firecrawl modules open no sockets on import, so they can come before the timeout below.
from vdl_tools.scrape_enrich.scraper.firecrawl.client import VENDOR_ERROR
from vdl_tools.scrape_enrich.scraper.firecrawl.org_site_keys import normalize_org_id
from vdl_tools.scrape_enrich.scraper.firecrawl.pipeline import scrape_websites_firecrawl
from vdl_tools.scrape_enrich.url_keys import website_domain
from vdl_tools.shared_tools.database_cache.database_models.web_scraping import ScrapeRun

import socket; socket.setdefaulttimeout(30)

# from common: commonly used functions
from vdl_tools.linkedin import org_loader as li
from vdl_tools.linkedin.utils.linkedin_url import extract_linkedin_id
from vdl_tools.scrape_enrich import display_name, website_quality
from vdl_tools.scrape_enrich.website_junk_rules import is_junk_summary
from vdl_tools.scrape_enrich.combine_crunchbase_candid_linkedin import combine_cb_cd_li
from vdl_tools.scrape_enrich.scraper.scrape_websites import extract_website_name, scrape_websites_psql
from vdl_tools.shared_tools import climatebert_adaptation as adp
from vdl_tools.shared_tools.all_source_organization_summarization import generate_summary_of_summaries, BASE_SUMMARY_OF_SUMMARIES_PROMPT
from vdl_tools.shared_tools.climate_landscape.diversity_keywords import DIVERSITY_BIPOC_DICT
from vdl_tools.shared_tools.climate_landscape.venture_backed_flag import add_venture_backed_flag
from vdl_tools.shared_tools.database_cache.database_utils import get_session
from vdl_tools.shared_tools.geotagging_prompting import geotag_texts_bulk
from vdl_tools.shared_tools.org_type_classifier import org_type_classifier
from vdl_tools.shared_tools.parquet_cache import read_dataframe, write_dataframe
from vdl_tools.shared_tools.tools.config_utils import get_configuration
from vdl_tools.shared_tools.tools.falsey_checks import coerced_bool
from vdl_tools.shared_tools.tools.logger import logger
from vdl_tools.shared_tools.web_summarization.website_summarization_cache_psql import (
    GENERIC_ORG_WEBSITE_PROMPT_TEXT,
)
from vdl_tools.shared_tools.web_summarization.website_summarization_psql import summarize_scraped_df

from vdl_tools.shared_tools.model_caches.climate_relevance_cache import generate_climate_relevance_predictions
import vdl_tools.scrape_enrich.geocode_v2 as geocode
import vdl_tools.scrape_enrich.process_images as images
import vdl_tools.scrape_enrich.tags_from_text as tft
import vdl_tools.shared_tools.common_functions as cf
from vdl_tools.shared_tools.model_caches.climate_relevance_cache import (
    CB_CD_MODEL_4OMINI,
    DEFAULT_CLIMATE_SYSTEM_PROMPT,
    DEFAULT_CLIMATE_PROMPT_FORMAT,
)


GLOBAL_CONFIG = get_configuration()


MAX_WORKERS = 200
N_PER_COMMIT = 200 # number of records to commit to the database at a time
MAX_SCRAPE_WEBSITES_WORKERS = int(os.environ.get("MAX_SCRAPE_WEBSITES_WORKERS", 5))
MIN_DESCRIPTION_LENGTH = 100
TEXT_FIELDS = ["Description", "Description_990", "Website Summary", "About LinkedIn"]


def get_website_summaries(
    df,
    website_column_scrape='Website_cb_cd',
    canonical_website_column='Website',
    linkedin_url_column='LinkedIn',
    skip_existing=True,
    summary_prompt=GENERIC_ORG_WEBSITE_PROMPT_TEXT,
    use_combined=True,
    max_workers=MAX_WORKERS,
    n_per_commit=N_PER_COMMIT,
    max_errors=1,
    max_scrape_websites_workers=MAX_SCRAPE_WEBSITES_WORKERS,
    site_owner_check=None,
    firecrawl=None,
):
    """Scrape each org's website and summarize the text.

    ``firecrawl``: ``None`` (the default) keeps the in-house scraper. To scrape through
    Firecrawl into the v2 tables instead, pass a dict of ``scrape_websites_firecrawl``'s
    arguments::

        firecrawl={
            "credit_ceiling": 5_000,                                  # required
            "org_id_columns": {"crunchbase": "uuid", "ein": "EIN"},  # optional
            "max_age_days": 180,                                      # optional
        }

    - ``credit_ceiling`` (required, > 0): the most Firecrawl credits this call may spend, the
      source URLs and the LinkedIn fallback together. A site already in the v2 tables is
      served from them for free, so the figure covers only what is due: get it from
      ``scrape_websites_firecrawl(urls, dry_run=True)``, which costs nothing.
    - ``org_id_columns`` (optional): id type (``"crunchbase"``, ``"ein"``, ``"nzi"``) -> the
      column of ``df`` that holds it. Each site is linked to those ids in ``org_site_keys``
      (D16), so it can be found by any of them. Without it, no ids are written.
    - Any other ``scrape_websites_firecrawl`` argument is passed through, for example
      ``max_age_days`` (re-fetch good text older than this; by default never),
      ``retry_failed_after_days`` (default 90), ``max_per_subpath``, ``single_page_websites``.
      ``max_errors`` defaults to this function's ``max_errors``. ``dry_run`` is refused here:
      estimate with ``scrape_websites_firecrawl`` directly.

    With ``firecrawl``, ``df`` also gets ``final_host``, the host each chosen website was served
    from, and only text whose stored verdict is ``ok`` or ``thin`` is summarized.

    ``site_owner_check``: ``display_name.pick_names`` arguments: ``id_col``, ``name_col``,
    ``final_host_col`` (a column of ``df``) or ``domain_cache``, and optionally ``dba_col``. When given, each org gets a
    ``display_name`` and a ``site_owner`` before anything is summarized. Only websites that end
    up on another domain (``final_host_col`` or ``domain_cache``) are asked who owns them; the
    rest are ``"own"``. Text from a site
    that belongs to an acquirer or is unrelated (``display_name.OFF_SITE_OWNERS``) is kept out
    of the org's ``Website Summary`` (D18). Needs ``use_combined``. With ``firecrawl``,
    ``final_host_col`` defaults to the ``final_host`` the scrape recorded.
    """
    if site_owner_check and not use_combined:
        raise ValueError("site_owner_check reads the combined text; pass use_combined=True")
    if site_owner_check and firecrawl is not None and not {"final_host_col", "domain_cache"} & set(site_owner_check):
        site_owner_check = {**site_owner_check, "final_host_col": "final_host"}
    if site_owner_check and not {"final_host_col", "domain_cache"} & set(site_owner_check):
        # Without either, every website counts as the org's own and nobody is asked.
        raise ValueError("site_owner_check needs final_host_col or domain_cache to find redirects")
    df_web, df = get_scraped_df(
        df,
        website_column_scrape=website_column_scrape,
        canonical_website_column=canonical_website_column,
        linkedin_url_column=linkedin_url_column,
        skip_existing=skip_existing,
        summary_prompt=summary_prompt,
        return_combined_res=use_combined,
        max_workers=max_scrape_websites_workers,
        max_errors=max_errors,
        firecrawl=firecrawl,
    )

    off_site_orgs = set()
    if site_owner_check:
        df_web, df, off_site_orgs = check_site_owners(
            df_web, df, website_column=canonical_website_column, **site_owner_check
        )

    # Filter out short texts
    summaries = summarize_scraped_df(
        df_web,
        prompt_str=summary_prompt,
        is_combined=use_combined,
        skip_existing=skip_existing,
        max_workers=max_workers,
        max_errors=max_errors,
        n_per_commit=n_per_commit,
    )

    summaries = {k.rstrip("/"): v for k, v in summaries.items() if v}
    df[website_column_scrape] = df[website_column_scrape].apply(lambda x: x.rstrip("/") if coerced_bool(x) else x)
    df[canonical_website_column] = df[canonical_website_column].apply(lambda x: x.rstrip("/") if coerced_bool(x) else x)

    df['extracted_website_key'] = df[canonical_website_column].apply(
        lambda x: extract_website_name(x)
        if coerced_bool(x) else None
    )
    summaries = {extract_website_name(k): v for k, v in summaries.items()}
    df['Website Summary'] = df['extracted_website_key'].map(summaries, None)
    if off_site_orgs:
        # Another org on the same site may own it, so the site was summarized; not for these.
        df.loc[df[site_owner_check["id_col"]].astype(str).isin(off_site_orgs), 'Website Summary'] = None

    return summaries, df


def check_site_owners(df_web, df, website_column, id_col, name_col, session=None, **pick_kwargs):
    """Name each org and say who its website belongs to, before the text is summarized.

    One ``display_name.pick_names`` call per org (cached), with the start of its scraped
    text. Sites whose every org is off-site (an acquirer's or unrelated, see
    ``display_name.OFF_SITE_OWNERS``) are dropped from ``df_web``, so they are not
    summarized.

    Returns
    -------
    tuple
        ``df_web`` without those sites; ``df`` with ``display_name`` and ``site_owner``;
        the set of ids (as str) of the off-site orgs.
    """
    keys = df[website_column].map(lambda url: extract_website_name(url) if coerced_bool(url) else None)
    texts = dict(zip(df_web['home_url'].map(extract_website_name), df_web['combined_text'], strict=True))
    rows = df.assign(scraped_text=keys.map(texts), _site_key=keys)
    rows = rows[rows['scraped_text'].notna()]
    if rows.empty:
        return df_web, df.assign(display_name=None, site_owner=None), set()

    def pick(session):
        return display_name.pick_names(
            rows, session, id_col, name_col,
            site_owner=True, website_col=website_column, text_col='scraped_text', **pick_kwargs,
        )

    if session is None:
        with get_session() as session:
            picks = pick(session)
    else:
        picks = pick(session)

    ids = df[id_col].astype(str)
    df = df.assign(
        display_name=ids.map(picks['display_name']),
        site_owner=ids.map(picks['site_owner']),
    )
    off = rows[rows[id_col].astype(str).map(picks['site_owner']).isin(display_name.OFF_SITE_OWNERS)]
    off_ids = set(off[id_col].astype(str))
    kept_keys = set(rows.loc[~rows[id_col].astype(str).isin(off_ids), '_site_key'])
    off_keys = set(off['_site_key']) - kept_keys
    df_web = df_web[~df_web['home_url'].map(extract_website_name).isin(off_keys)]
    logger.info(
        "Site owners: %d of %d orgs with text are on a site that is not theirs; %d site(s) not summarized",
        len(off_ids), len(rows), len(off_keys),
    )
    return df_web, df, off_ids


def choose_longer_text(
    row,
    summary_column='Summary',
    website_summary_column='Website Summary',
):
    website_summary = row[website_summary_column]
    if pd.isnull(website_summary):
        website_summary = ""
    general_summary = row[summary_column]
    if pd.isnull(general_summary):
        general_summary = ""
    if len(general_summary) >= len(website_summary):
        return general_summary
    return website_summary


def get_scraped_df(
    df,
    website_column_scrape='Website_cb_cd',
    canonical_website_column='Website',
    linkedin_url_column='LinkedIn',
    skip_existing=True,
    summary_prompt=GENERIC_ORG_WEBSITE_PROMPT_TEXT,
    return_combined_res=True,
    max_workers=MAX_WORKERS,
    n_per_commit=N_PER_COMMIT,
    max_errors=1,
    subpage_type='about',
    firecrawl=None,
):
    """Scrape each org's website, falling back to LinkedIn's site; return ``(df_web, df)``.

    ``df_web`` holds the scraped text of the sites that have some. ``df`` gets
    ``canonical_website_column``: the source URL, or LinkedIn's site when the source is blank
    or failed.

    ``firecrawl`` (off by default) scrapes through ``scrape_websites_firecrawl`` into the v2
    tables instead of the in-house scraper; ``get_website_summaries`` says what goes in it.
    """
    if linkedin_url_column not in df.columns:
        df[linkedin_url_column] = None

    if canonical_website_column not in df.columns:
        df[canonical_website_column] = df[website_column_scrape]

    if firecrawl is not None:
        if not return_combined_res:
            raise ValueError("firecrawl returns each org's combined text; pass return_combined_res=True")
        return get_scraped_df_firecrawl(
            df,
            firecrawl,
            website_column_scrape=website_column_scrape,
            canonical_website_column=canonical_website_column,
            linkedin_url_column=linkedin_url_column,
            max_errors=max_errors,
        )

    has_url_mask = df[website_column_scrape].notnull()

    with get_session() as session:
        df_web = scrape_websites_psql(
            # filter out null websites,
            urls=df[has_url_mask][website_column_scrape],
            session=session,
            skip_existing=skip_existing,
            subpage_type=subpage_type,
            n_per_commit=n_per_commit,
            max_errors=max_errors,
            summary_prompt=summary_prompt,
            return_combined_res=return_combined_res,
            max_workers=max_workers,
            verify_ssl=True,
        )


    if return_combined_res:
        web_success_mask = df_web['combined_text'].notnull()
        df_web_success = df_web[web_success_mask].copy()
        failed_urls = df_web[~web_success_mask]['home_url'].unique()

    else:
        web_success_mask = df_web['response_status_code'] == 200
        df_web_success = df_web[web_success_mask].copy()

        failed_urls = df_web[~web_success_mask & df_web['type'] == 'PageType.INDEX']['source'].unique()

    has_linkedin_mask = df[linkedin_url_column].notnull()
    failed_urls_linkedin_urls = df[df[website_column_scrape].isin(failed_urls) & has_linkedin_mask][linkedin_url_column].tolist()

    no_web_url_has_linkedin = df[~has_url_mask & has_linkedin_mask][linkedin_url_column].tolist()
    linkedin_urls = no_web_url_has_linkedin + failed_urls_linkedin_urls

    # Scrape LinkedIn for those that didn't have a url or their LinkedIn url didn't work
    if linkedin_urls:
        with get_session(GLOBAL_CONFIG) as session:
            df_linkedin = li.scrape_organizations_psql(
                linkedin_urls,
                session=session,
                api_key=GLOBAL_CONFIG['linkedin']['coresignal_api_key'],
                max_errors=max_errors,
            )

        original_li_id_to_website_url = {
            extract_linkedin_id(x['original_id']): x['website']
            for _, x in df_linkedin.iterrows()
            if x['website']
        }

        # Guard against the case where the LinkedIn url from original and from coresignal differ by
        # http vs https or or trailing slash
        df['extracted_linkedin_id'] = df[linkedin_url_column].apply(
            lambda x: extract_linkedin_id(x) if coerced_bool(x) else None
        )
        df[canonical_website_column] = df.apply(
            lambda x: original_li_id_to_website_url.get(
                x['extracted_linkedin_id'], x[canonical_website_column]
            ),
            axis=1,
        )

        # Now scrape them based on the websites we just got. Nothing to scrape when
        # no org sent to Coresignal came back with a website: df_web_linkedin_success
        # used to be assigned only in that case and concatenated in every case, which
        # raised NameError after the scraping above had already been paid for.
        df_web_for_scraping = df[df[linkedin_url_column].isin(linkedin_urls) & df[canonical_website_column].notnull()]
        if df_web_for_scraping.shape[0] > 0:
            with get_session() as session:
                df_web_linkedin = scrape_websites_psql(
                    # filter out null websites,
                    urls=df_web_for_scraping[canonical_website_column],
                    session=session,
                    skip_existing=skip_existing,
                    subpage_type="about",
                    n_per_commit=n_per_commit,
                    max_errors=max_errors,
                    summary_prompt=summary_prompt,
                    return_combined_res=return_combined_res,
                    max_workers=max_workers,
                )

            if return_combined_res:
                web_success_mask = df_web_linkedin['combined_text'].notnull()
            else:
                web_success_mask = df_web_linkedin['response_status_code'] == 200
            df_web_success = pd.concat([df_web_success, df_web_linkedin[web_success_mask]])

    return df_web_success, df


# The columns of scrape_websites_firecrawl's frame that this module reads.
FIRECRAWL_FRAME_COLUMNS = [
    'home_url', 'combined_text', 'text_quality', 'num_errors', 'last_attempt_result',
    'failure_reason', 'final_host',
]


def _utcnow():
    """Naive UTC now, the clock ``scrape_runs.started_at`` is written in."""
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def credits_used_since(since):
    """Firecrawl credits spent by every scrape run started at or after ``since`` (naive UTC).

    Read from ``scrape_runs``, which each run writes when it ends. A run started by someone else
    in the same window is counted too, so a budget built on this errs towards spending less.
    """
    with get_session() as session:
        rows = session.query(ScrapeRun.credits_used).filter(ScrapeRun.started_at >= since).all()
    return float(sum(used or 0 for (used,) in rows))


def firecrawl_org_ids(df, url_column, org_id_columns):
    """Each URL in ``url_column`` -> its orgs' ``(id_type, id_value)`` pairs, for ``org_site_keys``.

    ``org_id_columns`` maps an id type (``crunchbase``, ``ein``, ``nzi``, ...) to the column of
    ``df`` that holds it. Ids are spelled by ``normalize_org_id``; blanks and placeholders are
    dropped. Several orgs on one URL each add their ids.
    """
    out = {}
    urls = df[url_column]
    for id_type, column in (org_id_columns or {}).items():
        if column not in df.columns:
            raise KeyError(f"org_id_columns names {column!r} for {id_type}, which is not a column")
        for url, value in zip(urls, df[column], strict=True):
            if not coerced_bool(url):
                continue
            pair = normalize_org_id(id_type, value)
            if pair is not None:
                pairs = out.setdefault(url, [])
                if pair not in pairs:
                    pairs.append(pair)
    return out


def get_scraped_df_firecrawl(
    df,
    firecrawl,
    website_column_scrape='Website_cb_cd',
    canonical_website_column='Website',
    linkedin_url_column='LinkedIn',
    max_errors=1,
):
    """``get_scraped_df`` through Firecrawl (D12): scrape, then fall back to LinkedIn's site.

    ``firecrawl``: ``credit_ceiling`` (required), ``org_id_columns`` and any other
    ``scrape_websites_firecrawl`` argument; ``get_website_summaries`` describes each.

    LinkedIn's site is tried for an org whose source URL is blank, or whose site Firecrawl
    reached without getting usable text: dead, blocked, parked, garbled or empty. A
    ``vendor_error`` is Firecrawl's failure, not the site's: the next run retries it, so it does
    not send the org to Coresignal, a paid call. An org a credit stop cut off was never
    attempted and is not sent either.

    Returns
    -------
    tuple
        ``df_web``: one row per site with text (``home_url``, ``combined_text``, the stored
        verdict and attempt columns). ``df``: with ``canonical_website_column`` and
        ``final_host``, the host its website was served from.
    """
    options = dict(firecrawl)
    org_id_columns = options.pop("org_id_columns", None)
    ceiling = options.pop("credit_ceiling", None)
    if options.pop("dry_run", False):
        raise ValueError("for an estimate, run scrape_websites_firecrawl(urls, dry_run=True)")
    if not (ceiling and ceiling > 0):
        raise ValueError("firecrawl needs a positive credit_ceiling; get one from a dry run")
    options.setdefault("max_errors", max_errors)

    def key(url):
        return extract_website_name(url) if coerced_bool(url) else None

    def scrape(url_column, mask, credit_ceiling):
        rows = df[mask & df[url_column].map(coerced_bool)]
        if rows.empty:  # scrape_websites_firecrawl([]) returns a frame with no columns
            return pd.DataFrame(columns=FIRECRAWL_FRAME_COLUMNS)
        return scrape_websites_firecrawl(
            rows[url_column].tolist(),
            credit_ceiling=credit_ceiling,
            org_ids=firecrawl_org_ids(rows, url_column, org_id_columns) or None,
            **options,
        )

    since = _utcnow()
    df_web = scrape(website_column_scrape, pd.Series(True, index=df.index), ceiling)
    frames = [df_web]

    attempted = df_web.get('last_attempt_result', pd.Series(None, index=df_web.index)).notna()
    no_text = df_web['combined_text'].isna() & df_web['failure_reason'].ne(VENDOR_ERROR) & attempted
    failed_keys = set(df_web.loc[no_text, 'home_url'].map(key))
    has_url = df[website_column_scrape].map(coerced_bool)
    fallback = df[linkedin_url_column].map(coerced_bool) & (
        ~has_url | df[website_column_scrape].map(key).isin(failed_keys)
    )
    logger.info(
        "Websites: %d with text; %d orgs go to LinkedIn for a website (%d with no source URL)",
        int(df_web['combined_text'].notna().sum()), int(fallback.sum()), int((fallback & ~has_url).sum()),
    )

    if fallback.any():
        with get_session(GLOBAL_CONFIG) as session:
            df_linkedin = li.scrape_organizations_psql(
                df.loc[fallback, linkedin_url_column].tolist(),
                session=session,
                api_key=GLOBAL_CONFIG['linkedin']['coresignal_api_key'],
                max_errors=max_errors,
            )
        linkedin_website = {
            extract_linkedin_id(x['original_id']): x['website']
            for _, x in df_linkedin.iterrows()
            if x['website']
        }
        # LinkedIn urls from the source and from Coresignal can differ by scheme or a trailing slash
        linkedin_ids = df.loc[fallback, linkedin_url_column].map(extract_linkedin_id)
        df.loc[fallback, canonical_website_column] = [
            linkedin_website.get(linkedin_id, current)
            for linkedin_id, current in zip(linkedin_ids, df.loc[fallback, canonical_website_column], strict=True)
        ]
        # Only sites this run has not tried. LinkedIn often lists the same dead site, and an org
        # LinkedIn has no site for keeps its source URL: fetching those again would retry a
        # failed site twice in one run.
        def site(url):  # www.dead.org is the site dead.org failed on
            return website_domain(url) or key(url)

        tried = set(df_web['home_url'].map(site))
        new_site = fallback & ~df[canonical_website_column].map(site).isin(tried)
        logger.info("Websites: LinkedIn gave %d of %d orgs a site not tried this run", int(new_site.sum()), int(fallback.sum()))
        if new_site.any():
            left = ceiling - credits_used_since(since)
            if left > 0:
                frames.append(scrape(canonical_website_column, new_site, left))
            else:
                logger.warning("Websites: credit ceiling reached; LinkedIn's sites are not scraped this run")

    final_host = {}
    for frame in frames:
        final_host.update(zip(frame['home_url'].map(key), frame['final_host'], strict=True))
    # By the chosen website; an org whose Website arrived different from the scraped source
    # falls back to the source's host.
    df['final_host'] = df[canonical_website_column].map(key).map(final_host).fillna(
        df[website_column_scrape].map(key).map(final_host)
    )

    df_web = pd.concat(frames, ignore_index=True)
    df_web = df_web[df_web['combined_text'].notna()].drop_duplicates('home_url')
    return df_web, df


def _missing_description_mask(df, min_description_length=MIN_DESCRIPTION_LENGTH, description_col='Description'):
    """returns a filtering mask when the description is missing or too short"""
    return (
            (df[description_col].isnull()) |
            (df[description_col].str.len() < min_description_length)
    )


def prepare_for_relevance_model(
    df,
    max_workers=MAX_WORKERS,
    n_per_commit=N_PER_COMMIT,
    description_col='Description',
    firecrawl=None,
):
    """The relevance models require descriptive text.
    CB and Candid descriptions have shown to be enough text for the models to work.
    However, sometimes we are missing the descriptions from the original source.

    In this case, we will use summaries from their scraped websites.

    If the website urls are are missing, we will scrape LinkedIn for their website urls and descriptions.
    Then we
    """
    # Determine which organizations have missing descriptions or their descriptions are too short
    # Note: Assuming _missing_description_mask handles the column selection or defaults to 'Description' internally.
    # If it is hardcoded to 'Description', you might want to update it to use description_col as well.
    missing_descriptions_mask = _missing_description_mask(
        df,
        min_description_length=MIN_DESCRIPTION_LENGTH,
        description_col=description_col
    )

    # Scrape websites for those missing descriptions
    df_missing_descriptions = df[missing_descriptions_mask].copy()

    if df_missing_descriptions.shape[0] > 0:
        # Add the website summaries but only for those missing descriptions
        summaries_for_missing_desc, df_missing_descriptions = get_website_summaries(
            df_missing_descriptions,
            skip_existing=True,
            max_workers=max_workers,
            n_per_commit=n_per_commit,
            firecrawl=firecrawl,
        )
    else:
        summaries_for_missing_desc = {}
        df_missing_descriptions = pd.DataFrame()

    # UPDATED: Uses the custom column if provided, defaults to 'Description'
    df['text_for_relevance_model'] = df[description_col]

    if df_missing_descriptions.shape[0] > 0:
        df['Website Summary'] = df_missing_descriptions['Website Summary']
        # Don't judge relevance on a squatter's page.
        junk = pd.Series([
            is_junk_summary(summary, f"{name} {description}")
            for summary, name, description in zip(
                df['Website Summary'].fillna(''),
                df['Organization'].fillna(''),
                df[description_col].fillna(''),
            )
        ], index=df.index)
        if junk.any():
            logger.info("Ignoring %s junk website summaries for the relevance model", int(junk.sum()))
            df.loc[junk, 'Website Summary'] = None
        # For orgs with a short/missing description, prefer the website summary when available
        has_website_summary = df['Website Summary'].notnull()
        df.loc[has_website_summary, 'text_for_relevance_model'] = df.loc[has_website_summary, 'Website Summary']
    else:
        df['Website Summary'] = None

    # TO DO: Fix what happens when there is no website text
    # LinkedIn text? 990?

    logger.info(f"Dropping organizations with missing descriptions: {df['text_for_relevance_model'].isnull().sum()}")
    df = df[df['text_for_relevance_model'].notnull()].copy()
    return df


def run_relevance_model(
    df,
    model_name,
    idn,
    column_text='text_for_relevance_model',
    label_override_filepath=None,
    use_cached_results=True,
    system_prompt=None,
    prompt_format=None,
    prompt_name="climate_relevance_classification",
    n_per_commit=N_PER_COMMIT,
    max_workers=MAX_WORKERS,
):
    model_name_safe = model_name.replace("-", "_").replace(":", "_")

    if label_override_filepath:
        label_override_filepath = str(label_override_filepath).replace("MODEL_NAME_HOLDER", model_name_safe)

    df_with_predictions = generate_climate_relevance_predictions(
        df=df,
        column_text=column_text,
        idn=idn,
        model=model_name,
        use_cached_results=use_cached_results,
        system_prompt=system_prompt,
        prompt_format=prompt_format,
        label_override_filepath=label_override_filepath,
        prompt_name=prompt_name,
        n_per_commit=n_per_commit,
        max_workers=max_workers,
    )

    df_with_predictions.rename(columns={"prediction": "prediction_relevant", "probability": "probability_relevant"}, inplace=True)

    good_predictions_mask = df_with_predictions["prediction_relevant"].isin([0, 1])
    errors = df_with_predictions[~good_predictions_mask].copy()
    df_with_predictions = df_with_predictions[good_predictions_mask].copy()
    return df_with_predictions, errors


def add_geotags(
    df,
    text_fields=TEXT_FIELDS,
    max_workers=MAX_WORKERS,
    id_col='id',
    max_errors=2,
):
    ids_texts = []
    for _, row in df[[id_col] + text_fields].iterrows():
        text = "\n".join([row[col] for col in text_fields if row[col] and isinstance(row[col], str)])
        ids_texts.append((row[id_col], text))

    with get_session(GLOBAL_CONFIG) as session:
        ids_to_geotags = geotag_texts_bulk(
            ids_texts=ids_texts,
            session=session,
            use_cached_result=True,
            max_workers=max_workers,
            max_errors=max_errors,
        )

    df['Geo_Tags_Dicts'] = df[id_col].map(ids_to_geotags)
    df['Geo_Tags'] = df['Geo_Tags_Dicts'].apply(
        lambda geo_dicts_list: [v for geo_dict in geo_dicts_list for v in geo_dict.values() if v]
        if isinstance(geo_dicts_list, list) else []
    )
    return df


def add_climate_keywords(
    df,
    keyword_path,
    id_col='id',
    df_climate_kwds=None,
    text_fields=TEXT_FIELDS,
):
    # load kwd mapping table (here it is master_term: [list of search terms])
    # terms used in database search
    if df_climate_kwds is None:
        df_climate_kwds = pd.read_excel(keyword_path)
        cf.string2list(
            df_climate_kwds,
            ['broad_tags', 'bigram', 'unigram', 'search_terms']  # format as lists
        )

    df = tft.add_kwd_tags(
        df,
        df_climate_kwds,  # kwd mapping corpus grouped by kwd tag
        kwds='climate_kwds',  # column to store tags
        idCol=id_col,  # unique id column
        textcols=text_fields,  # text columns to search
        format_tagmap=True,  # explode search terms
        master_term='tag',  # name col with master term
        search_terms='search_terms',  # name of col with list of search terms
        add_related='broad_tags',  # name of col with manual list of add_related
        add_unigrams=True,  # add unigrams within 2 or more grams.
        add_bigrams=True,  # add bigrams within 3 or more grams
    )
    return df


def add_summary_of_summaries(
    df,
    text_fields=TEXT_FIELDS,
    id_col='id',
    use_cached_results=True,
    max_workers=MAX_WORKERS,
    summary_prompt=BASE_SUMMARY_OF_SUMMARIES_PROMPT,
    summary_column='Summary',
    n_per_commit=N_PER_COMMIT,
):

    # Remove all the rows that are missing all the text fields
    contains_at_least_one_text = (
        np.logical_or
        .reduce(
            [df[field].apply(coerced_bool) for field in text_fields]
        )
    )
    if not contains_at_least_one_text.all():
        logger.info(
            "Dropping %s rows that are missing all text fields for summarization",
            (~contains_at_least_one_text).sum()
        )
    df_for_summary = df[contains_at_least_one_text].copy()

    df_for_summary.fillna({col: "" for col in text_fields}, inplace=True)

    ids_text_lists = zip(
        df_for_summary[id_col].values,
        df_for_summary[text_fields].values.tolist()
    )

    ids_to_summaries = generate_summary_of_summaries(
        ids_text_lists,
        use_cached_results=use_cached_results,
        max_workers=max_workers,
        prompt_string=summary_prompt,
        n_per_commit=n_per_commit,
    )

    df[summary_column] = df[id_col].map(ids_to_summaries, None)
    return df


def log_major_step(text):
    full_text = "\n" + "*" * 100 + f"\n{text}\n" + "*" * 100
    logger.info(full_text)


def run_pipeline(
    paths,
    enrich_input_uri=None,
    meta_output_uri=None,
    relevance_results_uri=None,
    relevance_model_name=CB_CD_MODEL_4OMINI,
    relevance_model_system_prompt=DEFAULT_CLIMATE_SYSTEM_PROMPT,
    relevance_model_prompt_format=DEFAULT_CLIMATE_PROMPT_FORMAT,
    adaptation_model_id=adp.CPI_ADAPTATION_MODEL_2024_ID,
    num_records=None,
    run_process_images=False,
    id_col='id',
    text_fields=TEXT_FIELDS,
    label_override_filepath=None,
    max_workers=MAX_WORKERS,
    n_per_commit=N_PER_COMMIT,
    funding_rounds_uri=None,
    venture_backed_org_type_col='OrgType Prediction',
    website_max_errors=1,
    website_domain_cache_uri=None,
    website_quality_decisions_path=None,
    website_quality_review_path=None,
    site_owner_check=None,
    firecrawl=None,
):
    """Pure enrichment: scrape, summarize, classify, geocode, and write the meta artifact.

    When ``funding_rounds_uri`` (the UNFILTERED raw Crunchbase rounds parquet) is
    set, the ``venture_backed`` flag is attached from it right after the org-type
    prediction, using ``venture_backed_org_type_col`` for the grant-only rule.

    ``website_max_errors``: failed scrapes (and summaries) a website gets before
    it is never retried.

    When ``website_domain_cache_uri`` is set (local or ``s3://``), the website
    quality gate blanks junk website content before the summary of summaries;
    ``website_quality_decisions_path`` and ``website_quality_review_path`` are optional.

    ``site_owner_check`` (off by default): see ``get_website_summaries``; e.g.
    ``{"id_col": "id", "name_col": "Organization"}``. It costs one cached model call per
    org with website text: the cheap name model for most, and ``display_name.SITE_OWNER_REQUEST``
    for websites that end up on another domain. Where each website ends up comes from
    ``site_owner_check``'s ``final_host_col`` or ``domain_cache``. CFT turns it on in Phase 6 of
    docs/FIRECRAWL_ADAPTER_PLAN.md, with ``final_host`` from the new scrape tables, not the S3
    domain cache, whose redirect half D15 retires.

    ``firecrawl`` (off by default): scrape websites through Firecrawl into the v2 tables;
    ``get_website_summaries`` says what goes in it. Its ``credit_ceiling`` covers the whole run: the scrape for
    orgs missing a description and the scrape of the relevant orgs. With ``site_owner_check``,
    the check reads ``final_host`` from that scrape unless told otherwise. The website quality
    gate then reads the same v2 text the summarizer read.
    """
    run_started = _utcnow()

    def firecrawl_left():
        """``firecrawl`` with what is left of its credit ceiling, or None."""
        if firecrawl is None or "credit_ceiling" not in firecrawl:
            return firecrawl  # get_scraped_df_firecrawl says what is missing
        left = firecrawl.get("credit_ceiling", 0) - credits_used_since(run_started)
        if left <= 0:
            raise RuntimeError(
                f"Firecrawl credit ceiling of {firecrawl.get('credit_ceiling')} is used up; "
                "raise it or rerun (fetched sites are served from the cache)"
            )
        return {**firecrawl, "credit_ceiling": left}

    log_major_step("loading pre-processed combined crunchbase + candid data")
    if enrich_input_uri:
        df_cb_cd_full = read_dataframe(enrich_input_uri)
    else:
        # TODO: remove local-json fallback once callers pass enrich_input_uri
        df_cb_cd_full = pd.read_json(paths['enrich_input_file'])
    logger.info("Loaded %s organizations", len(df_cb_cd_full))

    if num_records:
        log_major_step(f"Filtering down to {num_records} records")
        n_per_source = round(num_records // 2)
        df_cb_cd = pd.concat([
            df_cb_cd_full[df_cb_cd_full['Data Source'] == "Crunchbase"].iloc[:n_per_source],
            df_cb_cd_full[df_cb_cd_full['Data Source'] == "Candid"].iloc[:n_per_source],
        ])
    else:
        df_cb_cd = df_cb_cd_full

    log_major_step("Preparing DF for relevance model")
    df_cb_cd = prepare_for_relevance_model(df_cb_cd, max_workers=max_workers, firecrawl=firecrawl_left())
    # Run Model for CB
    log_major_step("Running relevance model")
    df_cb_cd, df_cb_cd_errors = run_relevance_model(
        df=df_cb_cd,
        model_name=relevance_model_name,
        system_prompt=relevance_model_system_prompt,
        prompt_format=relevance_model_prompt_format,
        column_text='text_for_relevance_model',
        idn=id_col,
        label_override_filepath=label_override_filepath,
        n_per_commit=n_per_commit,
        max_workers=max_workers,
    )
    if relevance_results_uri:
        write_dataframe(
            df_cb_cd,
            relevance_results_uri,
            lineage={"source": "enrichment_pipeline.run_pipeline", "relevance_model": relevance_model_name},
        )
    else:
        # TODO: remove the local json once callers pass relevance_results_uri
        df_cb_cd.to_json(paths['relevance_model_results'], orient='records')

    df_relevant = df_cb_cd[df_cb_cd['prediction_relevant'] == 1].copy()
    logger.info(
        "Filtered to relevant orgs. Went from %s to %s orgs",
        df_cb_cd.shape[0],
        df_relevant.shape[0],
    )

    log_major_step("Generating website summaries")

    # Reset the canonical website column and let `get_website_summaries` fill it in
    if 'Website' in df_relevant.columns:
        df_relevant.pop('Website')

    summaries, df_relevant = get_website_summaries(
        df_relevant,
        skip_existing=True,
        max_workers=max_workers,
        n_per_commit=n_per_commit,
        max_errors=website_max_errors,
        site_owner_check=site_owner_check,
        firecrawl=firecrawl_left(),
    )

    df_relevant['extracted_website_key'] = df_relevant['Website'].apply(
        lambda x: extract_website_name(x)
        if coerced_bool(x) else None
    )
    summaries = {extract_website_name(k): v for k, v in summaries.items()}
    df_relevant['Website Summary'] = df_relevant['extracted_website_key'].map(summaries, None)

    # LinkedIn
    log_major_step("Scraping LinkedIn")
    with get_session() as session:
        df_linkedin = li.scrape_organizations_psql(
            urls=df_relevant[df_relevant['LinkedIn'].notnull()]["LinkedIn"],
            session=session,
            api_key=GLOBAL_CONFIG["linkedin"]["coresignal_api_key"],
            skip_existing=True,
            max_errors=1,
            n_per_commit=10,
        )

    df_linkedin.drop(columns=['summary'], inplace=True)
    df_linkedin.rename(
        columns={"about": "About LinkedIn", "name": "profile_name"},
        inplace=True,
    )
    # Combine the LinkedIn data
    df_relevant = combine_cb_cd_li(df_relevant, df_linkedin)
    # Now if the LinkedIn data from Coresignal is missing, assume it's a dead link
    # `datasource` is a column that is only present in the LinkedIn data

    # FIXME (ztawil): Better column naming patterns to know what is coming from where
    # https://airtable.com/appyWHEF7oCMjw6zR/tblvnllSFsnMOQrA1/viw8A93szuWwwCSjo/recf7V9RBN3CB0Sw6?blocks=hide
    df_relevant['Original LinkedIn'] = df_relevant['LinkedIn']
    df_relevant['LinkedIn'] = df_relevant.apply(
        lambda x: x['Original LinkedIn'] if coerced_bool(x['Original LinkedIn']) and coerced_bool(x['datasource']) else None,
        axis=1,
    )

    # Junk website summaries would spread into `Summary` and every model input
    # below. After LinkedIn, which sets `profile_name` (read by the gambling check).
    blanked_websites = set()
    if website_domain_cache_uri:
        log_major_step("Checking website quality")
        df_relevant, website_decisions = website_quality.gate_websites(
            df_relevant,
            domain_cache_uri=website_domain_cache_uri,
            decisions_path=website_quality_decisions_path,
            review_path=website_quality_review_path,
            id_col=id_col,
            scrape_backend="firecrawl" if firecrawl is not None else "inhouse",
        )
        blanked_websites = set(
            website_decisions.loc[website_decisions['action'] == 'remove_website', id_col]
        )

    log_major_step("Cleaning Text Fields")
    # Clean Text of Line Breaks, Tabs, Double Spaces
    for col in text_fields:
        condition = ~df_relevant[col].isna()
        if len(df_relevant[condition]) == 0:
            continue
        cf.clean_spaces_linebreaks_col(df_relevant, col)

    log_major_step("Running Adaptation/Mitigation Model")
    # Adaptation/Mitigation/Dual
    df_relevant['text'] = cf.join_strings_no_missing(df_relevant, text_fields)

    preds_adapt = adp.generate_predictions_adapt_mit_remote_sql(
        df_relevant,
        50,
        'id',
        'text',
        api_key=GLOBAL_CONFIG['baseten']['api_key'],
        model_id=adaptation_model_id,
    )
    df_relevant["predictions_adapt"] = df_relevant["id"].map(preds_adapt)
    df_relevant = df_relevant[df_relevant["predictions_adapt"].isin(["adaptation", "mitigation", "both"])]


    df_relevant = df_relevant[
        df_relevant['Description'].notnull() |
        df_relevant['Website Summary'].notnull() |
        df_relevant['About LinkedIn'].notnull()
    ].copy()

    df_relevant['missing_all_texts'] = df_relevant.apply(
        lambda x: all([not(coerced_bool(x[col])) for col in text_fields],),
        axis=1,
    )
    log_major_step(f"Removing any organizations without Description, Website Summary, or LinkedIn About: {df_relevant['missing_all_texts'].sum()}")
    if blanked_websites:
        logger.info(
            "Of these, %s had only a junk website summary, blanked by the website quality gate",
            int((df_relevant['missing_all_texts'] & df_relevant[id_col].isin(blanked_websites)).sum()),
        )
    df_relevant = df_relevant[~df_relevant['missing_all_texts']].copy()

    # ADD SUMMARY OF SUMMARIES
    log_major_step("Adding summary of summaries")
    df_relevant = add_summary_of_summaries(
        df_relevant,
        text_fields=text_fields,
        id_col='id',
        use_cached_results=True,
        max_workers=max_workers,
        n_per_commit=n_per_commit,
    )


    # PROCESS DIVERSITY TAGS
    log_major_step("Adding Diversity Tags")
    cf.string2list(df_relevant, ['diversity'])  # format as lists

    # Run Geotagging
    log_major_step("Geotagging")
    # fill missing values in TEXT_FIELDS with empty strings
    df_relevant.fillna({col: "" for col in text_fields}, inplace=True)
    df_relevant = add_geotags(df_relevant, text_fields=text_fields, max_workers=max_workers)

    # Geocode the HQ
    log_major_step("Geocoding")
    df_relevant = geocode.add_geo_lat_long(
        df_relevant,  # use file trimmed of <min search terms
        idCol="id",  # unique id column
        address="Location",  # address column
    )
    df_relevant = geocode.clean_geo(df_relevant, summarize_new_geo=False)

    # ADD CLIMATE KEYWORDS
    log_major_step("Adding climate keywords using simple n-gram match")
    # load kwd mapping table (here it is master_term: [list of search terms])
    # terms used in database search
    df_climate_kwds = pd.read_excel(
        paths['common_kwds'] / "climate_kwd_map_byTag.xlsx", engine='openpyxl'
    )
    cf.string2list(
        df_climate_kwds,
        ['broad_tags', 'bigram', 'unigram', 'search_terms']  # format as lists
    )
    df_relevant = add_climate_keywords(
        df=df_relevant,
        keyword_path=paths['common_kwds'] / "climate_kwd_map_byTag.xlsx",
        df_climate_kwds=df_climate_kwds,
        # Add the Sector_String column as a column to search
        text_fields=text_fields + ["Sector_String"],
    )

    # SEPARATE EQUITY AND APPROACH TAGS
    log_major_step("Separating 'climate equity' and 'approach' tags.")
    tag_attr = 'climate_kwds'
    equity = "Equity-Justice Mentions"

    equity_list = df_climate_kwds[df_climate_kwds.equity == 1].tag.tolist()
    approach_list = df_climate_kwds[df_climate_kwds.strategy == 1].tag.tolist()

    tags = df_relevant[tag_attr].apply(lambda x: [val[0] for val in x])

    # Underserved Community Words
    # Need to do this before we filter the tags
    underserved_kwds = ['justice', 'indigenous', 'low income', 'poverty', 'underserved', 'marginalized']
    df_relevant["Underserved Community Keywords"] = tags.apply(lambda x: [tag for tag in x if tag in underserved_kwds])

    df_relevant[equity] = tags.apply(lambda x: [tag for tag in x if tag in equity_list])
    df_relevant["Approach Tags"] = tags.apply(lambda x: [tag for tag in x if tag in approach_list])

    # strip equity and approach from main tags (minus tags flagged to keep with main tags)
    keep_list = df_climate_kwds[df_climate_kwds['eq_strat_keep'] == 1].tag.tolist()
    # set of tags to remove from main tags
    strip_tags = set(equity_list+approach_list) - set(keep_list)
    # remove weighted tags and renormalize weights
    tft.blacklist_wtd_tags(df_relevant, tag_attr, strip_tags)
    df_relevant[tag_attr] = df_relevant[tag_attr].apply(lambda x: [tag for tag in x if tag[0] not in strip_tags])

    # add 'climate equity' yes/no
    df_relevant[equity].fillna("", inplace=True)
    df_relevant["Any Equity-Justice Mention"] = df_relevant[equity].apply(
        lambda x: "no equity-justice mention" if len(x) == 0 else "equity-justice mention"
    )

    df_relevant["Any Underserved Community Mention"] = df_relevant["Underserved Community Keywords"].apply(
        lambda x: "no underserved community mention" if len(x) == 0 else "underserved community mention"
    )

    # Run Prediction for Organization Type
    log_major_step("Running Prediction for Organization Type")
    df_relevant = org_type_classifier.predict(df_relevant)

    # Venture-backed flag from the raw rounds (needs the org-type prediction above)
    if funding_rounds_uri:
        log_major_step("Adding venture_backed flag from raw Crunchbase funding rounds")
        df_relevant = add_venture_backed_flag(
            df_relevant,
            funding_rounds_uri,
            id_col=id_col,
            org_type_col=venture_backed_org_type_col,
        )
    else:
        logger.warning("funding_rounds_uri not set; skipping the venture_backed flag")

    if run_process_images:
        # Add Logos
        log_major_step("Adding Logos")
        df_relevant = images.add_profile_images(
            df_relevant,
            # name of file to store image urls
            paths['images_name'],
            paths['images_errors_name'],
            id_col='id',  # col for merging
            # local folder to hold image metadata files
            images_meta_path=paths['images_path'],
            name_col='Organization',  # use for image filename
            image_url='image_url',  # image source url
            # local directory to store image files
            image_directory=str(paths['images_path']) + "/image_files",
            # s3 bucket to store images
            bucket=paths['images_bucket'].stem,
            grayscale=False,  # convert to BW image
            load_existing=True,
        )
    else:
        df_relevant['Image_URL'] = ""

    df_relevant['uid'] = df_relevant.id

    logger.info(
        "\nWriting final file of %s US-based organizations enriched with metadata",
        len(df_relevant),
    )
    logger.info('\n df_relevant final\n%s', df_relevant['Data Source'].value_counts())
    # TODO: remove local xlsx/json writes once all consumers read meta_output_uri parquet
    cf.write_excel_no_hyper(df_relevant, paths['results_path']/'cb_cd_li_meta.xlsx')
    df_relevant.to_json(paths['results_path'] / "cb_cd_li_meta.json", orient='records')
    if meta_output_uri:
        write_dataframe(
            df_relevant,
            meta_output_uri,
            lineage={
                "source": "enrichment_pipeline.run_pipeline",
                "enrich_input_uri": enrich_input_uri,
                "row_count": len(df_relevant),
                "funding_rounds_uri": funding_rounds_uri,
                "venture_backed_org_type_col": (
                    venture_backed_org_type_col if funding_rounds_uri else None
                ),
            },
        )

    return df_relevant
