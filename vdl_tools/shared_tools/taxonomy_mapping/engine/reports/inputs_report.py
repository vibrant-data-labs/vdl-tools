"""
Report 1: the text we map from, and what to fix
===============================================

Is the text good enough to map, and which organizations need better text? The top of the page shows how many
organizations are mapped from their own website, how much more often those match the taxonomy, and what would give the
others better text. The largest organizations under each fix, doubtful websites and costs open on click. A list of every
organization that needs better text is written next to the page.

Reads a finished run's folder. No paid calls.
"""

from html import escape
from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    BLUE,
    DARK_INK,
    FIVE_TILES_STYLE,
    GREY,
    HEADLINE_STYLE,
    METHOD_OWNER,
    PALE,
    WHITE_INK,
    back_link,
    bar_row,
    html_table,
    key,
    model_name,
    more,
    tiles,
    write_page,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import percent
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.stopped_work import original_paths
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import read_record, read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

PAGE_FILE = "report1_inputs_check.html"
FIX_LIST_FILE = "text_to_fix.csv"
N_LISTED = 15                # organizations listed under each fix
N_NAMED = 3                  # organizations named next to each fix's bar
DOMINANT_SHARE = 0.75        # an organization with more of a fix's funding than this is pointed out
MIN_TO_COMPARE = 30          # an organization type needs this many of both kinds of text to be compared

# puts the number of a short bar right next to it
NUMBER_BESIDE_BAR = "<style>.bar i[style*=transparent]{justify-content:flex-start;padding-left:6px}</style>"

# what the mapping matches an organization on
WEBSITE, DESCRIPTION = "lines of work from its website", "lines of work from its description"
DESCRIPTION_ONLY, NOTHING = "its description only", "nothing"
# every value of text_status, with what it means here; blank: the description is still one text, if there is one
MAPPED_FROM = {"lines of work from website": WEBSITE, "lines of work from description": DESCRIPTION,
               "no lines of work": "", "site is another organization's": "", "no text sent": ""}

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


def load_organizations(folder: Path, record: dict, settings: MappingSettings) -> pd.DataFrame:
    """The run's organizations, with "funding", "mapped from" (their text), "fix" (from fix_needed), "matched" (matches
    any entry) and "in_checked" (matches a checked-level entry)."""
    orgs = read_table(folder, record["files"]["orgs"])
    unknown = set(orgs["text_status"]) - set(MAPPED_FROM)
    if unknown:
        raise ValueError(f"text_status values this report doesn't know: {sorted(unknown)}")
    orgs["funding"] = orgs["Funding"].fillna(0)
    without_lines = orgs["has_description"].map({True: DESCRIPTION_ONLY, False: NOTHING})
    orgs["mapped from"] = orgs["text_status"].map(MAPPED_FROM).replace("", None).fillna(without_lines)
    orgs["fix"] = fix_needed(orgs)
    paths = original_paths(folder, settings)
    orgs["matched"] = orgs["uid"].isin(paths["uid"])
    orgs["in_checked"] = orgs["uid"].isin(paths.dropna(subset=[settings.checked_level])["uid"])
    return orgs


def billions(usd: float) -> str:
    """Dollars as '$12.6B'."""
    return f"${usd / 1e9:,.1f}B"


# ---------------------------------------------------------------------------
# The top of the page
# ---------------------------------------------------------------------------

def input_tiles(orgs: pd.DataFrame, record: dict, extraction_note: str, settings: MappingSettings) -> str:
    """The five large numbers."""
    checked, n_all = settings.checked_level, len(orgs)
    count = orgs["mapped from"].value_counts().reindex([WEBSITE, DESCRIPTION, DESCRIPTION_ONLY, NOTHING], fill_value=0)
    in_checked = 100 * orgs.groupby("mapped from")["in_checked"].mean().reindex(count.index)
    n_no_lines, n_no_site = count[DESCRIPTION_ONLY] + count[NOTHING], orgs["Website"].isna().sum()

    steps = record.get("steps") or {}
    spent = f"${sum(step['spent_usd'] for step in steps.values()):,.0f}" if steps else "–"
    if not steps:
        cost_note = "This run's record holds no costs"
    elif "extraction" in steps:
        cost_note = f"${steps['extraction']['spent_usd']:,.0f} of it to read the organizations' text"
    else:
        cost_note = f"Not included: reading the organizations' text ({extraction_note})"
    return tiles([
        (f"{count[WEBSITE]:,}", f"organizations ({percent(100 * count[WEBSITE] / n_all)}) are mapped from their own website",
         f"{percent(in_checked[WEBSITE])} of them match a {checked}"),
        (f"{count[DESCRIPTION]:,}", f"organizations ({percent(100 * count[DESCRIPTION] / n_all)}) are mapped from a short "
         "description", f"{percent(in_checked[DESCRIPTION])} of them match a {checked}"),
        (f"{n_no_lines:,}", f"organizations ({100 * n_no_lines / n_all:.1f}%) have no lines of work",
         f"{count[NOTHING]:,} of them have no text at all"),
        (f"{n_no_site:,}", f"organizations ({percent(100 * n_no_site / n_all)}) have no website on file",
         f"For {METHOD_OWNER}: find one"),
        (spent, "is what this run's AI steps cost", cost_note)])


def website_helps(orgs: pd.DataFrame) -> bool:
    """Whether organizations mapped from their website match a checked-level entry more often than those mapped from a
    description. False when a run has only one of the two."""
    share = orgs.groupby("mapped from")["in_checked"].mean()
    return bool(share.get(WEBSITE, 0) > share.get(DESCRIPTION, 1))


def text_source_section(orgs: pd.DataFrame, settings: MappingSettings) -> list[str]:
    """How often organizations match, by the text they are mapped from."""
    top, middle, checked = settings.levels
    if website_helps(orgs):
        heading = f"Organizations mapped from their own website match a {checked} more often"
    else:
        heading = "How often organizations match, by the text they are mapped from"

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
        f"short description in our data instead.{compared}</p>",
        key([(words, color, "") for words, color, _ in outcomes]), *rows]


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


def cautions(orgs: pd.DataFrame, units: pd.DataFrame, n_waiting: int, settings: MappingSettings) -> list[str]:
    """What to know before acting on the fixes."""
    texts = []
    if n_waiting:
        texts.append(f"The checker hasn't answered for {n_waiting:,} texts, so the shares that match a "
                     f"{settings.checked_level} may still rise.")
    if website_helps(orgs):
        texts.append("A website may help less than the shares above suggest. Organizations without a usable website may "
                     "differ in other ways, and we haven't tested what happens when one is added.")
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


def cost_table(record: dict, extraction_note: str, settings: MappingSettings) -> str:
    """What each paid step cost in this run, from its record."""
    steps = record.get("steps")
    if not steps:
        return "<p>This run's record holds no costs.</p>"
    checked, checker = settings.checked_level, model_name(settings.checker_model)
    names = {"extraction": "An AI model reads each organization's text and lists its lines of work",
             "full_pass": f"Jev scores every text against every {', '.join(settings.levels[:-1])} and {checked}",
             "checker": f"The checker ({checker}) reads the {checked}s with an uncertain score",
             "deep_pass": f"Jev scores the {settings.deepest_level_plural} under likely {checked}s"}
    rows = []
    for step, name in names.items():
        if step in steps:
            answers = steps[step]["answers_from"]
            rows.append({"step": name, "requests": f"{sum(answers.values()):,}",
                         "answered by new calls": f"{answers['new calls']:,}", "cost": f"${steps[step]['spent_usd']:,.2f}"})
        elif step == "extraction":                 # no organization was new, so this run read no text
            rows.append({"step": name, "requests": "", "answered by new calls": "", "cost": extraction_note})
    return ("<p>What this run paid for. Answers stored by earlier runs are used again at no cost.</p>"
            + html_table(pd.DataFrame(rows)))


def terms_box(orgs: pd.DataFrame, settings: MappingSettings) -> str:
    """The words this page uses."""
    return (
        "<div class='terms'><b>Line of work:</b> one kind of work an organization does, listed by an AI model from its website "
        "or description. <b>Short description:</b> the one-paragraph description in our data (Crunchbase, Candid). "
        "<b>Mapped from:</b> the text we compare with the taxonomy. Most short descriptions are also compared as one extra "
        f"text. <b>Funding:</b> all funding on record in Crunchbase and Candid, {billions(orgs['funding'].sum())} for all "
        "organizations. <b>Jev:</b> a fast scoring model that compares each text with each taxonomy entry. <b>Checker:</b> an "
        f"AI model that reads the {settings.checked_level}s Jev was unsure about.</div>")


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------

def build_report(folder: Path, out_folder: Path, settings: MappingSettings, page: dict) -> Path:
    """
    Write Report 1 for one run, and the list of organizations that need better text.

    Parameters:
        folder: The run's folder.
        out_folder: Where the page and the list go.
        settings: The taxonomy's settings.
        page: The project's own words for this run, all optional: "extraction_note" (who paid for the extraction, when
            the run read no new text) and "progress_url".

    Returns:
        The page's path.
    """
    record = read_record(folder)
    orgs = load_organizations(folder, record, settings)
    units = read_table(folder, record["files"]["units"], ["unit_kind", "specificity"])
    checks = read_table(folder, record["files"]["checks"], ["activity_id", "answered"])
    n_waiting = int((~checks.groupby("activity_id")["answered"].any()).sum())       # texts without any answer yet
    extraction_note = page.get("extraction_note", "reused from an earlier extraction")

    n_kind = units["unit_kind"].value_counts()
    title = f"{settings.project}: the text we map from, and what to fix"
    html = [
        back_link(page.get("progress_url")),
        f"<h1>{title}</h1>",
        f"<p class='sub'>Based on {len(orgs):,} organizations and {len(units):,} texts: {n_kind.get('line of work', 0):,} "
        f"lines of work (one kind of work an organization does) and {n_kind.get('description', 0):,} short descriptions.</p>",
        input_tiles(orgs, record, extraction_note, settings),
        *text_source_section(orgs, settings),
        *fixes_section(orgs),
        *cautions(orgs, units, n_waiting, settings),
        "<h2>More detail</h2>",
        more("Words used here", [terms_box(orgs, settings)]),
        more("The largest organizations under each fix", largest_by_fix(orgs)) if (orgs["fix"] != "").any() else "",
        doubtful_websites(orgs),
        more("What each step cost", [cost_table(record, extraction_note, settings)]),
        "<p class='sub' style='margin-top:28px'>Written by <code>inputs_report.py</code> (vdl-tools) from stored results; "
        "no new AI calls.</p>"]
    search = (f"The text the {settings.taxonomy_name} mapping reads: where each organization's text comes from, which "
              "organizations need better text, and what the paid steps cost.")
    out_file = write_page(html, title, search, out_folder, PAGE_FILE,
                          style=HEADLINE_STYLE + FIVE_TILES_STYLE + NUMBER_BESIDE_BAR)

    # every organization that needs better text, the most funding first
    fix_list = orgs[orgs["fix"] != ""].sort_values("funding", ascending=False)
    fix_list = fix_list[["uid", "Organization", "Website", "fix", "mapped from", "funding", "in_checked"]]
    fix_list.columns = ["uid", "Organization", "Website", "what_to_do", "mapped_from", "funding_usd",
                        f"matches_a_{settings.checked_level.lower()}"]
    fix_list.to_csv(Path(out_folder) / FIX_LIST_FILE, index=False)
    return out_file
