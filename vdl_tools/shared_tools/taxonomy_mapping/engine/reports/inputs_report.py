"""
Report 1: the text we map from, and what to fix
===============================================

Which organizations have text to map from, and which need better text? The top of the page shows where each
organization's text comes from and what would give the others better text. The largest organizations under each fix and
doubtful websites open on click. A list of every organization that needs better text is written next to the page.

Reads only the organizations and their texts, so it can run before the mapping. Report 3 shows how often each kind of
text matches, and what the run cost. No paid calls.
"""

from html import escape
from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    BLUE,
    DARK_INK,
    GREY,
    HEADLINE_STYLE,
    METHOD_OWNER,
    PALE,
    WHITE_INK,
    back_link,
    bar_row,
    html_table,
    key,
    more,
    stacked_bar,
    tiles,
    write_page,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import percent
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.text_sources import (
    DESCRIPTION,
    DESCRIPTION_ONLY,
    NOTHING,
    WEBSITE,
    mapped_from,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import RECORD_FILE, TABLE_FILES, read_record, read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

PAGE_FILE = "report1_inputs_check.html"
FIX_LIST_FILE = "text_to_fix.csv"
N_LISTED = 15                # organizations listed under each fix
N_NAMED = 3                  # organizations named next to each fix's bar
DOMINANT_SHARE = 0.75        # an organization with more of a fix's funding than this is pointed out

# puts the number of a short bar right next to it
NUMBER_BESIDE_BAR = "<style>.bar i[style*=transparent]{justify-content:flex-start;padding-left:6px}</style>"

# what would give an organization better text, and why it needs it
FIND, COLLECT, READ, REPLACE = ("Find a website", "Collect the website's text again", "Read the text by hand",
                                "Find the right website")
WHY_FIX = {FIND: "None is on file.",
           COLLECT: "A website is on file, but it gave no usable text.",
           READ: "We had text, but no lines of work came out of it.",
           REPLACE: "The text we collected is about another organization."}


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------

def fix_needed(orgs: pd.DataFrame) -> pd.Series:
    """For organizations without lines of work from their own website, what would give them better text (a WHY_FIX key);
    blank for the others. Each organization gets one fix."""
    no_web = orgs["mapped from"] != WEBSITE
    # text went in but nothing came out: the website gave no lines of work (so the description was tried),
    # or the text sent gave none at all
    nothing_out = (orgs["first_text"] == "website") | (orgs["text_status"] == "no lines of work")
    # a later line overrides an earlier one
    fix = pd.Series("", index=orgs.index)
    fix[no_web & orgs["Website"].notna()] = COLLECT
    fix[no_web & orgs["Website"].isna()] = FIND
    fix[no_web & nothing_out] = READ
    fix[no_web & (orgs["site_match"] == "no")] = REPLACE         # the extraction says the text isn't theirs
    return fix


def load_organizations(folder: Path, files: dict[str, str]) -> pd.DataFrame:
    """The run's organizations, with "funding", "mapped from" (their text) and "fix" (from fix_needed)."""
    orgs = read_table(folder, files["orgs"])
    orgs["funding"] = orgs["Funding"].fillna(0)
    orgs["mapped from"] = mapped_from(orgs)
    orgs["fix"] = fix_needed(orgs)
    return orgs


def billions(usd: float) -> str:
    """Dollars as '$12.6B'."""
    return f"${usd / 1e9:,.1f}B"


# ---------------------------------------------------------------------------
# The top of the page
# ---------------------------------------------------------------------------

def input_tiles(orgs: pd.DataFrame) -> str:
    """The four large numbers."""
    n_all = len(orgs)
    count = orgs["mapped from"].value_counts().reindex([WEBSITE, DESCRIPTION, DESCRIPTION_ONLY, NOTHING], fill_value=0)
    n_no_lines, n_no_site = count[DESCRIPTION_ONLY] + count[NOTHING], orgs["Website"].isna().sum()

    def lines_each(source):
        """The average number of lines of work, for organizations with this kind of text."""
        return f"{orgs.loc[orgs['mapped from'] == source, 'n_lines'].mean():.1f} lines of work each on average" if count[source] else ""
    return tiles([
        (f"{count[WEBSITE]:,}", f"organizations ({percent(100 * count[WEBSITE] / n_all)}) are mapped from their own website",
         lines_each(WEBSITE)),
        (f"{count[DESCRIPTION]:,}", f"organizations ({percent(100 * count[DESCRIPTION] / n_all)}) are mapped from a short "
         "description", lines_each(DESCRIPTION)),
        (f"{n_no_lines:,}", f"organizations ({100 * n_no_lines / n_all:.1f}%) have no lines of work",
         f"{count[NOTHING]:,} of them have no text at all"),
        (f"{n_no_site:,}", f"organizations ({percent(100 * n_no_site / n_all)}) have no website on file",
         f"For {METHOD_OWNER}: find one")])


def text_source_section(orgs: pd.DataFrame) -> list[str]:
    """One bar: where each organization's text comes from."""
    share = 100 * orgs["mapped from"].value_counts(normalize=True)
    sources = [(WEBSITE, "Its own website", BLUE, WHITE_INK), (DESCRIPTION, "Its short description", PALE, DARK_INK),
               (DESCRIPTION_ONLY, "Only the description itself, with no lines of work", GREY, DARK_INK),
               (NOTHING, "No text", DARK_INK, WHITE_INK)]
    sources = [(name, share[source], color, ink) for source, name, color, ink in sources if source in share]
    return [
        "<h2>Where each organization's text comes from</h2>",
        "<p>An AI model lists each organization's lines of work from its website. If the website can't be used, it reads the "
        "short description in our data instead. Report 3 shows how often each kind of text matches the taxonomy.</p>",
        key([(name, color, "") for name, _, color, _ in sources]),
        stacked_bar([(f"{name}: {width:.1f}%", width, percent(width) if width >= 4 else "", color, ink)
                     for name, width, color, ink in sources])]


def fixes_section(orgs: pd.DataFrame) -> list[str]:
    """The organizations without lines of work from their own website, by what would give them better text."""
    to_fix = orgs[orgs["fix"] != ""]
    if to_fix.empty:
        return [f"<h2>For {METHOD_OWNER}: how to get better text</h2>",
                "<p>Every organization has lines of work from its own website.</p>"]
    counts = to_fix["fix"].value_counts()
    # some organizations without a website need another fix first
    n_elsewhere = to_fix["Website"].isna().sum() - counts.get(FIND, 0)
    rows = []
    for fix, n in counts.items():
        group = to_fix[to_fix["fix"] == fix].sort_values("funding", ascending=False)
        funding, largest = group["funding"].sum(), group.iloc[0]
        below = WHY_FIX[fix]
        if fix == FIND and n_elsewhere:
            below += f" ({n_elsewhere:,} more without one are under other fixes.)"
        below += f" {billions(funding)} of funding."
        if len(group) > N_NAMED and largest["funding"] > DOMINANT_SHARE * funding:
            below += f" {escape(largest['Organization'])} alone holds {billions(largest['funding'])} of it."
        below += " Most funding: " + ", ".join(escape(name) for name in group["Organization"].head(N_NAMED))
        # a short bar has its number next to it
        words, width = f"{n:,} ({percent(100 * n / len(to_fix))})", 100 * n / counts.max()
        if width > 30:
            parts = [(words, width, words, BLUE, WHITE_INK)]
        else:
            parts = [(words, width, "", BLUE, WHITE_INK), (words, 30, words, "transparent", DARK_INK)]
        rows.append(bar_row(fix, below, parts))
    return [
        f"<h2>For {METHOD_OWNER}: how to get better text for {len(to_fix):,} organizations</h2>",
        "<p>These have no lines of work from their own website. Each is counted once, under one fix. The full list, largest "
        f"funding first: <a href='{FIX_LIST_FILE}'>{FIX_LIST_FILE}</a>.</p>", *rows]


def cautions(orgs: pd.DataFrame, units: pd.DataFrame) -> list[str]:
    """What to know before acting on the fixes."""
    texts = []
    if (orgs["fix"] != "").any():
        texts.append("Some organizations may have closed, so there may be no website to find. We haven't checked how many.")
    lines = units[units["unit_kind"] == "line of work"]
    if len(lines):
        texts.append(f"A website doesn't make the text specific. {percent(100 * (lines['specificity'] != 'specific').mean())} "
                     "of all lines of work name only a broad area, or no subject. Report 4 shows where that matters.")
    return ["<h2>Before you act on these</h2>", *[f"<p>{text}</p>" for text in texts]]


# ---------------------------------------------------------------------------
# The detail that opens on click
# ---------------------------------------------------------------------------

def organizations_table(orgs: pd.DataFrame, with_note: bool = False) -> str:
    """Organizations with their website and text, the most funding first; with_note adds the extraction's note on the
    website."""
    orgs = orgs.sort_values("funding", ascending=False)
    table = orgs[["Organization"]].assign(**{"website on file": orgs["Website"].fillna("none"),
                                             "funding ($M)": (orgs["funding"] / 1e6).map("{:,.1f}".format),
                                             "mapped from": orgs["mapped from"]})
    if with_note:
        table["why (the extraction's note)"] = orgs["site_match_evidence"]
    return html_table(table)


def largest_by_fix(orgs: pd.DataFrame) -> list[str]:
    """The organizations with the most funding under each fix."""
    html = []
    for fix, n in orgs.loc[orgs["fix"] != "", "fix"].value_counts().items():
        html += [f"<h3>{fix}: {n:,}</h3>", organizations_table(orgs[orgs["fix"] == fix].nlargest(N_LISTED, "funding"))]
    return html


def doubtful_websites(orgs: pd.DataFrame) -> str:
    """Websites the extraction judged to be another organization's, and the unclear ones whose text we still use."""
    wrong = orgs[orgs["site_match"] == "no"]
    # most organizations marked "unclear" have no website text at all, so only these depend on that judgement
    unclear = orgs[(orgs["site_match"] == "unclear") & (orgs["mapped from"] == WEBSITE)]
    html = ["<p>The extraction compares each website with the organization's name and description. It judged "
            f"{len(wrong):,} to be another organization's, so we don't use their text.</p>"]
    if len(wrong):
        html.append(organizations_table(wrong, with_note=True))
    if len(unclear):
        html += [f"<p>For these {len(unclear):,} it could not tell, and we still use the website's text. They are worth a "
                 "look.</p>", organizations_table(unclear, with_note=True)]
    return more(f"Websites that may not be the organization's own ({len(wrong):,} wrong, {len(unclear):,} unclear)", html)


def terms_box(orgs: pd.DataFrame) -> str:
    """The words this page uses."""
    return (
        "<div class='terms'><b>Line of work:</b> one kind of work an organization does, listed by an AI model from its website "
        "or description. <b>Short description:</b> the one-paragraph description in our data (Crunchbase, Candid). "
        "<b>Mapped from:</b> the text we compare with the taxonomy. Most short descriptions are also compared as one extra "
        f"text. <b>Funding:</b> all funding on record in Crunchbase and Candid, {billions(orgs['funding'].sum())} for all "
        "organizations.</div>")


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------

def build_report(folder: Path, out_folder: Path, settings: MappingSettings, page: dict) -> Path:
    """
    Write Report 1 for one run, and the list of organizations that need better text.

    Parameters:
        folder: The run's folder, finished or not: run_mapping writes the two tables this reads before the mapping.
        out_folder: Where the page and the list go.
        settings: The taxonomy's settings.
        page: The project's own words for this run; Report 1 uses only "progress_url", if there is one.

    Returns:
        The page's path.
    """
    # an unfinished run has no record yet; an earlier one can have its tables under other names
    files = read_record(folder)["files"] if (Path(folder) / RECORD_FILE).exists() else TABLE_FILES
    orgs = load_organizations(folder, files)
    units = read_table(folder, files["units"], ["unit_kind", "specificity"])

    n_kind = units["unit_kind"].value_counts()
    title = f"{settings.project}: the text we map from, and what to fix"
    html = [
        back_link(page.get("progress_url")),
        f"<h1>{title}</h1>",
        f"<p class='sub'>Based on {len(orgs):,} organizations and {len(units):,} texts: {n_kind.get('line of work', 0):,} "
        f"lines of work (one kind of work an organization does) and {n_kind.get('description', 0):,} short descriptions.</p>",
        input_tiles(orgs),
        *text_source_section(orgs),
        *fixes_section(orgs),
        *cautions(orgs, units),
        "<h2>More detail</h2>",
        more("Words used here", [terms_box(orgs)]),
        more("The largest organizations under each fix", largest_by_fix(orgs)) if (orgs["fix"] != "").any() else "",
        doubtful_websites(orgs),
        "<p class='sub' style='margin-top:28px'>Written by <code>inputs_report.py</code> (vdl-tools) from stored results; "
        "no new AI calls.</p>"]
    search = (f"The text the {settings.taxonomy_name} mapping reads: where each organization's text comes from, and "
              "which organizations need better text.")
    out_file = write_page(html, title, search, out_folder, PAGE_FILE, style=HEADLINE_STYLE + NUMBER_BESIDE_BAR)

    # every organization that needs better text, the most funding first
    fix_list = orgs[orgs["fix"] != ""].sort_values("funding", ascending=False)
    fix_list = fix_list[["uid", "Organization", "Website", "fix", "mapped from", "funding"]]
    fix_list.columns = ["uid", "Organization", "Website", "what_to_do", "mapped_from", "funding_usd"]
    fix_list.to_csv(Path(out_folder) / FIX_LIST_FILE, index=False)
    return out_file
