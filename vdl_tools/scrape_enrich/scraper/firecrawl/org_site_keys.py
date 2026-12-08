"""Find an org's scraped site from a Crunchbase uuid, an EIN or an NZI id (D16, VIB-70).

``org_site_keys`` links a source org id to the home key of the site fetched for
it. ``scrape_websites_firecrawl(..., org_ids=...)`` writes the links as it runs;
``backfill_org_site_keys`` writes them once for sites already in the v2 tables;
``site_for_org`` reads them. All three spell ids through ``normalize_org_id``,
so an EIN written ``01-0114035`` by Candid and ``010114035`` by Giving Tuesday
is one id.

Main functions
--------------
normalize_org_id        the one spelling of an id: EIN digits, uuid lowercase
site_for_org            the sites one id was linked to, newest ``last_seen`` first
project_org_ids         the ids and websites of the project org frames
backfill_org_site_keys  link those ids to sites already scraped; dry run by default

Run the backfill from the repo root (``--apply`` writes; without it, a dry run)::

    python -m vdl_tools.scrape_enrich.scraper.firecrawl.org_site_keys
"""

from __future__ import annotations

import argparse
import datetime as dt
import re
from collections.abc import Callable
from numbers import Integral
from pathlib import Path

import pandas as pd
from sqlalchemy import func

from vdl_tools.scrape_enrich.scraper.firecrawl import markdown_clean as mc
from vdl_tools.scrape_enrich.url_keys import extract_website_name
from vdl_tools.shared_tools.climate_landscape.mapping_dataset import mapping_dataset_uri
from vdl_tools.shared_tools.database_cache.database_models.web_scraping import (
    OrgSiteKey,
    WebPagesParsedV2,
    WebPagesScrapedV2,
)
from vdl_tools.shared_tools.database_cache.database_utils import get_session
from vdl_tools.shared_tools.parquet_cache import read_dataframe
from vdl_tools.shared_tools.project_config import get_s3_paths
from vdl_tools.shared_tools.tools.logger import logger

EIN_DIGITS = 9
# vdl_tools/scrape_enrich/scraper/firecrawl/ -> vdl-tools repo -> the directory holding the repos
ED_TRACKER_DIR = Path(__file__).resolve().parents[4].parent / "ed_tracker"
ED_TRACKER_KEY = "final_results_clean"  # key in ed_tracker paths.ini [s3_paths]
LOOKUP_CHUNK = 1000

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
REPORT_COLUMNS = (
    "ids",
    "invalid_ids",
    "links_to_cached_sites",
    "already_linked",
    "new_links",
    "renormalized",
    "merged",
)


def _utcnow() -> dt.datetime:
    """Return the current time as naive UTC, like ``BaseMixin.date_added``."""
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def normalize_org_id(id_type, id_value) -> tuple[str, str] | None:
    """Spell a source org id the one way ``org_site_keys`` stores it.

    Parameters
    ----------
    id_type : str
        ``crunchbase``, ``ein``, ``nzi`` or another source; case and
        surrounding space are ignored.
    id_value : str, int or float
        The id as the source frame holds it. A whole float (an id read
        through a float column) is read as the integer.

    Returns
    -------
    tuple of (str, str) or None
        ``(id_type, id_value)``: an EIN as its nine digits (dashes and
        spaces dropped, leading zeros an integer column lost put back), a
        Crunchbase uuid lowercase, any other id as its stripped string.
        None for a blank type or value, an EIN with no digits or more than
        nine, and a float that is not whole.
    """
    id_type = str(id_type).strip().lower() if id_type is not None else ""
    if not id_type or id_value is None or isinstance(id_value, bool):
        return None
    if isinstance(id_value, float):
        if id_value != id_value or not id_value.is_integer():  # NaN, or not an id
            return None
        id_value = int(id_value)
    value = str(int(id_value)) if isinstance(id_value, Integral) else str(id_value).strip()
    if id_type == "ein":
        value = re.sub(r"\D", "", value)
        if not value or len(value) > EIN_DIGITS:
            return None
        value = value.zfill(EIN_DIGITS)
    elif id_type == "crunchbase":
        value = value.lower()
    if not value or value.lower() in ("nan", "none", "<na>"):
        return None
    return id_type, value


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
                OrgSiteKey.last_seen.desc(),
                OrgSiteKey.cleaned_home_key,
            )
            .all()
        )
        frame = pd.DataFrame([r._asdict() for r in rows], columns=list(SITE_COLUMNS))
    unusable = ~frame["text_quality"].isin(mc.COMBINABLE_VERDICTS)
    frame.loc[unusable, "combined_text"] = None
    return frame


# ---------------------------------------------------------------------------
# The backfill
# ---------------------------------------------------------------------------


def _long_ids(
    df: pd.DataFrame,
    source: str,
    columns: dict[str, str],
) -> pd.DataFrame:
    """Turn id columns into one row per (website, id).

    Parameters
    ----------
    df : pandas.DataFrame
        An org frame with a ``Website`` column.
    source : str
        The frame's URI, kept on every row.
    columns : dict of str to str
        An ``id_type`` to the column holding it.

    Returns
    -------
    pandas.DataFrame
        ``url``, ``id_type``, ``id_value``, ``source``; rows with no id dropped.
    """
    parts = [
        pd.DataFrame(
            {
                "url": df["Website"],
                "id_type": id_type,
                "id_value": df[column],
                "source": source,
            }
        )
        for id_type, column in columns.items()
    ]
    out = pd.concat(parts, ignore_index=True)
    return out[out["id_value"].notna()].reset_index(drop=True)


def project_org_ids(
    cft_uri: str | None = None,
    ed_tracker_uri: str | None = None,
) -> pd.DataFrame:
    """Read the ids and websites of the project org frames.

    Parameters
    ----------
    cft_uri : str, optional
        ``cb_cd_li_meta_mapped`` (Climate Finance Tracker); by default the
        one pinned in climate-landscape's paths.ini.
    ed_tracker_uri : str, optional
        The ed_tracker org frame (``enriched_data_clean``); by default the
        one pinned in ed_tracker's paths.ini.

    Returns
    -------
    pandas.DataFrame
        ``url``, ``id_type`` (``crunchbase`` or ``ein``), ``id_value`` as
        the frame holds it, and ``source``, the frame's URI.

    Notes
    -----
    In ``cb_cd_li_meta_mapped`` a Crunchbase row's id is ``uuid`` and a
    Candid row's is ``id``, its EIN. The ed_tracker frame has ``uuid`` on
    Crunchbase rows and ``ein`` on Giving Tuesday rows. Neither frame holds
    NZI ids; NZI orgs are linked by the pipeline's ``org_ids`` as they are
    scraped.
    """
    cft_uri = cft_uri or mapping_dataset_uri()
    ed_tracker_uri = ed_tracker_uri or get_s3_paths(ED_TRACKER_DIR / "paths.ini")[ED_TRACKER_KEY]
    cft = read_dataframe(cft_uri, columns=["Website", "uuid", "id", "Data Source"])
    cft = cft.assign(ein=cft["id"].where(cft["Data Source"].eq("Candid")))
    ed = read_dataframe(ed_tracker_uri, columns=["Website", "uuid", "ein"])
    return pd.concat(
        [
            _long_ids(cft, cft_uri, {"crunchbase": "uuid", "ein": "ein"}),
            _long_ids(ed, ed_tracker_uri, {"crunchbase": "uuid", "ein": "ein"}),
        ],
        ignore_index=True,
    )


def _home_rows(session, keys: list[str]) -> dict:
    """Read the home page row of every key that has one.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        A session on the v2 tables.
    keys : list of str
        Home keys.

    Returns
    -------
    dict
        A home key to its ``(source_url, final_host, run_id)``, as the
        pipeline records them.
    """
    out = {}
    for i in range(0, len(keys), LOOKUP_CHUNK):
        for row in session.query(
            WebPagesScrapedV2.cleaned_key,
            WebPagesScrapedV2.source_url,
            WebPagesScrapedV2.home_url,
            WebPagesScrapedV2.final_host,
            WebPagesScrapedV2.run_id,
        ).filter(
            WebPagesScrapedV2.cleaned_key.in_(keys[i : i + LOOKUP_CHUNK]),
            WebPagesScrapedV2.page_type == mc.HOME_PAGE_TYPE,
        ):
            out[row.cleaned_key] = (row.source_url or row.home_url, row.final_host, row.run_id)
    return out


def _renormalize(session, existing: dict, dry_run: bool) -> tuple[dict, dict]:
    """Respell stored ids with ``normalize_org_id``, merging rows that become one.

    Parameters
    ----------
    session : sqlalchemy.orm.Session
        A session on the v2 tables.
    existing : dict
        ``(id_type, id_value, cleaned_home_key)`` to its ``OrgSiteKey`` row.
    dry_run : bool
        True counts and changes nothing.

    Returns
    -------
    tuple of (dict, dict)
        Per ``id_type``, rows respelled and rows merged into another link to
        the same site. A merged link keeps the earliest ``first_seen`` and
        the newest sighting's ``last_seen``, ``source_url``, ``final_host``
        and ``run_id``.
    """
    groups: dict[tuple, list] = {}
    for pk, row in existing.items():
        normalized = normalize_org_id(row.id_type, row.id_value)
        if normalized is not None and normalized != pk[:2]:
            groups.setdefault((*normalized, pk[2]), []).append(row)
    renormalized, merged = {}, {}
    for new_pk, olds in groups.items():
        kept = existing.get(new_pk)
        renormalized[new_pk[0]] = renormalized.get(new_pk[0], 0) + len(olds)
        merged[new_pk[0]] = merged.get(new_pk[0], 0) + len(olds) - (kept is None)
        if dry_run:
            continue
        rows = olds + ([kept] if kept is not None else [])
        newest = max(rows, key=lambda r: r.last_seen or dt.datetime.min)
        if kept is None:
            kept = OrgSiteKey(id_type=new_pk[0], id_value=new_pk[1], cleaned_home_key=new_pk[2])
            session.add(kept)
        kept.first_seen = min((r.first_seen for r in rows if r.first_seen), default=None)
        kept.last_seen = newest.last_seen
        kept.source_url = newest.source_url
        kept.final_host = newest.final_host
        kept.run_id = newest.run_id
        for old in olds:
            session.delete(old)
    return renormalized, merged


def backfill_org_site_keys(
    links: pd.DataFrame,
    *,
    session=None,
    dry_run: bool = True,
    clock: Callable[[], dt.datetime] = _utcnow,
) -> pd.DataFrame:
    """Link source org ids to sites already in the v2 tables.

    First respells every stored ``org_site_keys`` id with
    ``normalize_org_id``, merging rows that turn out to be the same link.
    Then adds a link for each id whose website's home key has a home page
    row. Links already stored are left as they are, so a second run adds
    nothing.

    Parameters
    ----------
    links : pandas.DataFrame
        ``url``, ``id_type``, ``id_value``, as ``project_org_ids`` returns.
    session : sqlalchemy.orm.Session, optional
        A session on the v2 tables; one is opened from the config when None.
    dry_run : bool, default True
        True reads and counts and writes nothing.
    clock : callable, optional
        Returns the time written to a new link's ``first_seen`` and
        ``last_seen``, naive UTC.

    Returns
    -------
    pandas.DataFrame
        One row per ``id_type``: ``REPORT_COLUMNS``. ``ids`` is the distinct
        normalized ids in ``links``, ``invalid_ids`` the rows whose id
        could not be normalized, ``links_to_cached_sites`` the distinct
        (id, home key) pairs with a home page row, split into
        ``already_linked`` and ``new_links`` (written unless ``dry_run``).
        ``renormalized`` and ``merged`` count stored rows respelled and
        merged.

    Notes
    -----
    A new link gets the ``run_id``, ``source_url`` and ``final_host`` of
    the home page row, like a pipeline link, and ``first_seen`` equal to
    ``last_seen``: the time of the backfill.
    """
    normalized = [
        normalize_org_id(t, v) for t, v in zip(links["id_type"], links["id_value"], strict=True)
    ]
    keys = [extract_website_name(u) if isinstance(u, str) else None for u in links["url"]]
    invalid = pd.Series(
        [t for (t, n) in zip(links["id_type"], normalized, strict=True) if n is None]
    )
    ids = {n for n in normalized if n is not None}
    wanted = {(*n, k) for n, k in zip(normalized, keys, strict=True) if n is not None and k}

    with get_session(session=session) as session:
        existing = {
            (r.id_type, r.id_value, r.cleaned_home_key): r for r in session.query(OrgSiteKey)
        }
        renormalized, merged = _renormalize(session, existing, dry_run)
        stored = {(*(normalize_org_id(t, v) or (t, v)), k) for (t, v, k) in existing}
        homes = _home_rows(session, sorted({k for (_, _, k) in wanted}))
        cached = {pk for pk in wanted if pk[2] in homes}
        new = sorted(cached - stored)
        if not dry_run:
            now = clock()
            for id_type, id_value, key in new:
                source_url, final_host, run_id = homes[key]
                session.add(
                    OrgSiteKey(
                        id_type=id_type,
                        id_value=id_value,
                        cleaned_home_key=key,
                        source_url=source_url,
                        final_host=final_host,
                        run_id=run_id,
                        first_seen=now,
                        last_seen=now,
                    )
                )

    def per_type(items) -> pd.Series:
        return pd.Series([pk[0] for pk in items], dtype=object).value_counts()

    report = pd.DataFrame(
        {
            "ids": per_type(ids),
            "invalid_ids": invalid.value_counts(),
            "links_to_cached_sites": per_type(cached),
            "already_linked": per_type(cached & stored),
            "new_links": per_type(new),
            "renormalized": pd.Series(renormalized, dtype=int),
            "merged": pd.Series(merged, dtype=int),
        },
        columns=list(REPORT_COLUMNS),
    )
    report = report.fillna(0).astype(int).rename_axis("id_type").sort_index()
    logger.info(
        "org_site_keys backfill (%s): %s new links, %s stored rows respelled",
        "dry run" if dry_run else "written",
        int(report["new_links"].sum()),
        int(report["renormalized"].sum()),
    )
    return report


def main(argv=None) -> int:
    """Run the backfill from the command line; a dry run unless ``--apply``.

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
        description="Link project org ids to sites already in the v2 tables (org_site_keys)."
    )
    parser.add_argument("--apply", action="store_true", help="write; without it, a dry run")
    parser.add_argument("--cft-uri", default=None, help="cb_cd_li_meta_mapped parquet")
    parser.add_argument("--ed-tracker-uri", default=None, help="ed_tracker org frame parquet")
    args = parser.parse_args(argv)

    links = project_org_ids(
        cft_uri=args.cft_uri,
        ed_tracker_uri=args.ed_tracker_uri,
    )
    for source, n in links["source"].value_counts().items():
        print(f"{source}: {n} ids")
    report = backfill_org_site_keys(links, dry_run=not args.apply)
    print("written" if args.apply else "dry run, nothing written")
    print(report.to_string())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
