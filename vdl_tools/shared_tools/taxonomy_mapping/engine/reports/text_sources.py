"""
What text each organization is mapped from
==========================================

Used by Report 1 (how many organizations have each kind of text) and Report 3 (how often each kind matches).
"""

from html import escape

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    BLUE,
    DARK_INK,
    GREY,
    PALE,
    WHITE_INK,
    bar_row,
    key,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import percent
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

MIN_TO_COMPARE = 30          # an organization type needs this many of both kinds of text to be compared

# what the mapping matches an organization on
WEBSITE, DESCRIPTION = "lines of work from its website", "lines of work from its description"
DESCRIPTION_ONLY, NOTHING = "its description only", "nothing"
# every value of text_status, with what it means here; blank: the description is still one text, if there is one
MAPPED_FROM = {"lines of work from website": WEBSITE, "lines of work from description": DESCRIPTION,
               "no lines of work": "", "site is another organization's": "", "no text sent": ""}


def mapped_from(orgs: pd.DataFrame) -> pd.Series:
    """The text each organization is mapped from: WEBSITE, DESCRIPTION, DESCRIPTION_ONLY or NOTHING."""
    unknown = set(orgs["text_status"]) - set(MAPPED_FROM)
    if unknown:
        raise ValueError(f"text_status values this report doesn't know: {sorted(unknown)}")
    without_lines = orgs["has_description"].map({True: DESCRIPTION_ONLY, False: NOTHING})
    return orgs["text_status"].map(MAPPED_FROM).replace("", None).fillna(without_lines)


def match_rate_section(orgs: pd.DataFrame, matched: np.ndarray, in_checked: np.ndarray, settings: MappingSettings) -> list[str]:
    """
    How often organizations match, by the text they are mapped from (for Report 3).

    Parameters:
        orgs: The run's organizations.
        matched, in_checked: For each organization, whether it matches any entry, and a checked-level entry.
    """
    top, middle, checked = settings.levels
    orgs = orgs.assign(**{"mapped from": mapped_from(orgs), "matched": matched, "in_checked": in_checked})
    share = orgs.groupby("mapped from")["in_checked"].mean()
    # False when a run has only one of the two kinds of text
    website_helps = share.get(WEBSITE, 0) > share.get(DESCRIPTION, 1)
    if website_helps:
        heading = f"Organizations mapped from their own website match a {checked} more often"
        caution = (" Adding a website may help less than this suggests: organizations without a usable one may differ in "
                   "other ways, and we haven't tested it.")
    else:
        heading, caution = "How often organizations match, by the text they are mapped from", ""

    # the same comparison within each organization type, in case the two kinds of text hold different types
    by_type = orgs.groupby(["Org Type", "mapped from"])["in_checked"].agg(["mean", "size"]).unstack()
    by_type = by_type.reindex(columns=pd.MultiIndex.from_product([["mean", "size"], [WEBSITE, DESCRIPTION]]))
    by_type = by_type[(by_type["size"] >= MIN_TO_COMPARE).all(axis=1)]["mean"]
    compared = "; ".join(f"{escape(name.lower().replace(' ', '-'))}, {percent(100 * row[WEBSITE])} against {percent(100 * row[DESCRIPTION])}"
                         for name, row in by_type.iterrows())
    compared = f" Website against description, by type of organization: {compared}." if compared else ""

    outcomes = [(f"Matches a {checked}", BLUE, WHITE_INK), (f"Stops at a {middle} or {top}", PALE, DARK_INK),
                ("Matches nothing", GREY, DARK_INK)]
    names = {WEBSITE: "Its own website", DESCRIPTION: "Its short description",
             DESCRIPTION_ONLY: "Only the description itself"}
    rows = []
    for source, name in names.items():
        group = orgs[orgs["mapped from"] == source]
        if group.empty:
            continue
        reach, any_match = group["in_checked"].mean(), group["matched"].mean()
        shares = [100 * reach, 100 * (any_match - reach), 100 * (1 - any_match)]
        lines = f"{group['n_lines'].mean():.1f} lines of work each on average"
        if source == DESCRIPTION_ONLY:
            lines = "no lines of work"
        rows.append(bar_row(name, f"{len(group):,} organizations ({100 * len(group) / len(orgs):.1f}%), {lines}",
                            [(f"{words}: {share:.1f}%", share, f"{share:.0f}%" if share >= 4 else "", color, ink)
                             for share, (words, color, ink) in zip(shares, outcomes)]))
    return [
        f"<h2>{heading}</h2>",
        "<p>An AI model lists each organization's lines of work from its website. If the website can't be used, it reads the "
        f"short description in our data instead.{compared}{caution}</p>",
        key([(words, color, "") for words, color, _ in outcomes]), *rows]
