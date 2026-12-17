"""Find an org's scraped site from a Crunchbase uuid, an EIN or an NZI id (D16, VIB-70).

``org_site_keys`` links a source org id to the home key of the site fetched for
it. ``scrape_websites_firecrawl(..., org_ids=...)`` writes the links as it runs
and ``site_for_org`` reads them. Both spell ids through ``normalize_org_id``,
so an EIN written ``01-0114035`` by Candid and ``010114035`` by Giving Tuesday
is one id.

Main functions
--------------
normalize_org_id  the one spelling of an id: EIN digits, uuid lowercase
org_ids_by_url    a frame's id columns as ``scrape_websites_firecrawl``'s ``org_ids``
site_for_org      the sites one id was linked to, newest ``last_seen`` first
"""

from __future__ import annotations

import re
from numbers import Integral, Real

import pandas as pd
from sqlalchemy import func

from vdl_tools.scrape_enrich.scraper.firecrawl import markdown_clean as mc
from vdl_tools.shared_tools.database_cache.database_models.web_scraping import (
    OrgSiteKey,
    WebPagesParsedV2,
    WebPagesScrapedV2,
)
from vdl_tools.shared_tools.database_cache.database_utils import get_session

EIN_DIGITS = 9
# An integer column drops an EIN's leading zero; prefixes start at 01, so 8 digits is the least.
EIN_MIN_DIGITS = 8
_WHOLE_NUMBER = re.compile(r"^(\d+)\.0+$")  # "77.0": an id that went through a float column

SITE_COLUMNS = (
    "id_type",
    "id_value",
    "cleaned_home_key",
    "final_host",
    "text_quality",
    "combined_text",
    "first_seen",
    "last_seen",
    "run_id",
    "source_url",
)


def normalize_org_id(id_type, id_value) -> tuple[str, str] | None:
    """Spell a source org id the one way ``org_site_keys`` stores it.

    Parameters
    ----------
    id_type : str
        ``crunchbase``, ``ein``, ``nzi`` or another source; case and
        surrounding space are ignored.
    id_value : str, int or float
        The id as the source frame holds it. A whole float, or a string
        such as ``"77.0"`` (an id read through a float column), is read as
        the integer.

    Returns
    -------
    tuple of (str, str) or None
        ``(id_type, id_value)``: an EIN as its nine digits (dashes and
        spaces dropped, leading zeros an integer column lost put back), a
        Crunchbase uuid lowercase, any other id as its stripped string.
        None for a blank type or value, an EIN that is not 8 or 9 digits or
        is all zeros (a placeholder), and a number that is not whole.
    """
    id_type = str(id_type).strip().lower() if id_type is not None else ""
    if not id_type or id_value is None or isinstance(id_value, bool):
        return None
    if isinstance(id_value, Real) and not isinstance(id_value, Integral):
        id_value = float(id_value)
        if id_value != id_value or not id_value.is_integer():  # NaN, or not an id
            return None
        id_value = int(id_value)
    value = str(int(id_value)) if isinstance(id_value, Integral) else str(id_value).strip()
    value = _WHOLE_NUMBER.sub(r"\1", value)
    if id_type == "ein":
        value = re.sub(r"\D", "", value)
        if not EIN_MIN_DIGITS <= len(value) <= EIN_DIGITS or not value.strip("0"):
            return None
        value = value.zfill(EIN_DIGITS)
    elif id_type == "crunchbase":
        value = value.lower()
    if not value or value.lower() in ("nan", "none", "<na>"):
        return None
    return id_type, value


def org_ids_by_url(df, url_column, org_id_columns) -> dict[str, list[tuple[str, str]]]:
    """Each URL in ``url_column`` -> its orgs' ``(id_type, id_value)`` pairs: the ``org_ids``
    that ``scrape_websites_firecrawl`` writes to ``org_site_keys``.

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
            if not (isinstance(url, str) and url.strip()):
                continue
            pair = normalize_org_id(id_type, value)
            if pair is not None:
                pairs = out.setdefault(url, [])
                if pair not in pairs:
                    pairs.append(pair)
    return out


def site_for_org(
    id_type: str,
    id_value,
    session=None,
) -> pd.DataFrame:
    """Return the sites an org id was linked to and their text.

    Reads the v2 tables only: nothing is fetched and no credits are spent.

    Parameters
    ----------
    id_type : str
        ``crunchbase``, ``ein``, ``nzi`` or another source.
    id_value : str, int or float
        The id in any spelling ``normalize_org_id`` accepts.
    session : sqlalchemy.orm.Session, optional
        A session on the v2 tables; one is opened from the config when None.
        A session passed in is committed and closed on return, as
        ``get_session`` does.

    Returns
    -------
    pandas.DataFrame
        ``SITE_COLUMNS``, one row per linked site, newest ``last_seen``
        first; empty when the id is blank or never linked. ``final_host``
        is where the home page is served from now (the link's own value
        when the page row is gone), ``text_quality`` the org verdict and
        ``combined_text`` the org text, null unless the verdict is ``ok``
        or ``thin``, as ``scrape_websites_firecrawl`` returns it.
    """
    normalized = normalize_org_id(id_type, id_value)
    if normalized is None:
        return pd.DataFrame(columns=list(SITE_COLUMNS))
    with get_session(session=session) as session:
        rows = (
            session.query(
                OrgSiteKey.id_type,
                OrgSiteKey.id_value,
                OrgSiteKey.cleaned_home_key,
                func.coalesce(
                    WebPagesScrapedV2.final_host,
                    OrgSiteKey.final_host,
                ).label("final_host"),
                WebPagesParsedV2.text_quality,
                WebPagesParsedV2.combined_text,
                OrgSiteKey.first_seen,
                OrgSiteKey.last_seen,
                OrgSiteKey.run_id,
                OrgSiteKey.source_url,
            )
            .outerjoin(
                WebPagesParsedV2,
                WebPagesParsedV2.cleaned_home_key == OrgSiteKey.cleaned_home_key,
            )
            .outerjoin(
                WebPagesScrapedV2,
                WebPagesScrapedV2.cleaned_key == OrgSiteKey.cleaned_home_key,
            )
            .filter(
                OrgSiteKey.id_type == normalized[0],
                OrgSiteKey.id_value == normalized[1],
            )
            .order_by(
                OrgSiteKey.last_seen.desc().nullslast(),
                OrgSiteKey.cleaned_home_key,
            )
            .all()
        )
        frame = pd.DataFrame([r._asdict() for r in rows], columns=list(SITE_COLUMNS))
    unusable = ~frame["text_quality"].isin(mc.COMBINABLE_VERDICTS)
    frame.loc[unusable, "combined_text"] = None
    return frame
