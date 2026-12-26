"""
Report 1: inputs check
======================

Is the text good enough to map, and which organizations need a fix first? The page shows:

1. where each organization's text comes from, by count and by funding;
2. what would add website text: every organization without lines of work from its own website, by the fix it needs;
3. websites that aren't the organization's own, as judged by the extraction;
4. what the paid steps cost.

Reads a finished run's folder. No paid calls. Moved from oneearth/jev/solutions/inputs_report.py.
"""

from pathlib import Path

import altair as alt
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    FOLD_JS,
    FOLD_STYLE,
    back_link,
    bullets,
    fold,
    fold_labels,
    html_table,
    model_name,
    svg,
    write_page,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import read_record, read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

PAGE_FILE = "report1_inputs_check.html"
TOP_N = 15                               # organizations listed under each fix

# the text groups (from text_status), in the order the page lists them, with their names on the page
TEXT_GROUPS = {"lines of work from website": "lines of work from its website",
               "lines of work from description": "lines of work from its short description",
               "no lines of work": "text sent, but no lines of work came out",
               "site is another organization's": "its website is another organization's",
               "no text sent": "no text at all"}
GROUP_COLORS = ["#1b5e3a", "#e0a040", "#c98a8a", "#9e6a9e", "#c0504d"]

# column widths of the "what would add website text" rows
FIX_GRID = "<style>.g-fix{grid-template-columns:14px minmax(380px,4fr) 110px 110px}</style>"
# what would give an organization lines of work from its own website, by why it has none (page order)
FIXES = {"site shows another organization": "Find the organization's own website: the one on file shows "
                                            "another organization",
         "no lines of work": "Check the text by hand: we sent its text, but no lines of work came out of it",
         "no site on file": "Find a website: none on file",
         "site gave no text": "Scrape the website on file again: it gave no usable text"}
# for the summary's "biggest single fix": what is wrong with that organization's text, by its fix
FIX_SENTENCE = {"site shows another organization": "The website on file, {site}, shows another organization.",
                "no lines of work": "We sent its text (website {site}), and no lines of work came out of it.",
                "no site on file": "No website is on file for it.",
                "site gave no text": "The website on file is {site}, and it gave no usable text."}


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------

def fix_needed(orgs: pd.DataFrame) -> pd.Series:
    """For organizations without lines of work from their own website, what would give them some (a FIXES
    key); blank for the others. Each organization gets one fix, checked in this order."""
    no_web = orgs["text_status"] != "lines of work from website"
    other_org = orgs["site_match"] == "no"                       # the extraction says the site isn't theirs
    # text went in but nothing came out: the website gave no lines of work (so the description was tried),
    # or the text sent gave none at all
    nothing_out = (orgs["first_text"] == "website") | (orgs["text_status"] == "no lines of work")
    out = pd.Series("", index=orgs.index)
    out[no_web & ~other_org & orgs["Website"].notna()] = "site gave no text"
    out[no_web & ~other_org & orgs["Website"].isna()] = "no site on file"
    out[no_web & ~other_org & nothing_out] = "no lines of work"
    out[no_web & other_org] = "site shows another organization"
    return out


def matched_on(orgs: pd.DataFrame) -> pd.Series:
    """What the mapping matches each organization on now, in words."""
    lines_from = orgs["text_status"].map({"lines of work from website": "lines of work from its website",
                                          "lines of work from description": "lines of work from its description"})
    # with no lines of work, the description is still one text, if there is one
    return lines_from.fillna(orgs["has_description"].map({True: "its description only", False: "nothing"}))


# ---------------------------------------------------------------------------
# Sections: each returns its part of the page, and the numbers the summary needs
# ---------------------------------------------------------------------------

def group_chart(table: pd.DataFrame) -> alt.Chart:
    """Organizations and funding by where their text comes from (stacked to 100%)."""
    names = list(TEXT_GROUPS.values())
    table = table.assign(tip=lambda t: t["group"] + ": " + t["label"])
    return alt.Chart(table).mark_bar().encode(
        y=alt.Y("weight:N", title=None, sort=["% of organizations", "% of funding"]),
        x=alt.X("share:Q", title=None, axis=alt.Axis(format="%"), stack="normalize"),
        color=alt.Color("group:N", sort=names, scale=alt.Scale(domain=names, range=GROUP_COLORS),
                        legend=alt.Legend(title=None, orient="bottom", columns=3, labelLimit=300)),
        order=alt.Order("rank:Q"), description="tip:N",
    ).properties(width=560, height=80)


def text_sources(orgs: pd.DataFrame) -> tuple[list[str], pd.DataFrame]:
    """Organizations and funding by where their text comes from. Also returns that table."""
    total_usd = orgs["funding"].sum()
    names = list(TEXT_GROUPS.values())
    by_group = (orgs.groupby("group").agg(organizations=("uid", "size"), funding=("funding", "sum"))
                .reindex(names).fillna(0))
    by_group["% of organizations"] = 100 * by_group["organizations"] / len(orgs)
    by_group["% of funding"] = 100 * by_group["funding"] / total_usd
    chart_rows = []
    for g in names:
        r = by_group.loc[g]
        label = f"{int(r['organizations']):,} organizations, ${r['funding'] / 1e9:,.1f}B"
        for weight in ("% of organizations", "% of funding"):
            chart_rows.append({"group": g, "weight": weight, "share": r[weight], "rank": names.index(g), "label": label})
    group_table = by_group.reset_index().rename(columns={"group": "text from"})
    group_table["organizations"] = group_table["organizations"].astype(int).map("{:,}".format)
    group_table["funding ($B)"] = (group_table.pop("funding") / 1e9).round(1)
    group_table["% of organizations"] = group_table["% of organizations"].round(1)
    group_table["% of funding"] = group_table["% of funding"].round(1)
    html = ["<h2 id='sources'>Where each organization's text comes from</h2>",
            "<p>Share of organizations and of funding in each group. Hover over a bar for its numbers.</p>",
            svg(group_chart(pd.DataFrame(chart_rows))), html_table(group_table)]
    return html, by_group


def website_fixes(orgs: pd.DataFrame) -> tuple[list[str], str]:
    """The organizations without lines of work from their own website, by what would give them some: one row per
    fix, largest funding first, each opening to its largest organizations. Also returns the summary sentence."""
    n_no_web = int((orgs["text_status"] != "lines of work from website").sum())
    if int((orgs["fix"] != "").sum()) != n_no_web:
        raise ValueError("every organization without website lines of work needs exactly one fix")
    heading = "<h2 id='fixes'>What would add website text, largest first</h2>"
    if n_no_web == 0:
        nothing = "Every organization has lines of work from its own website."
        return [heading, f"<p>{nothing}</p>"], f"<b>Website text:</b> {nothing[0].lower()}{nothing[1:]}"
    fixes = (orgs[orgs["fix"] != ""].groupby("fix").agg(organizations=("uid", "size"), funding=("funding", "sum"))
             .reindex(list(FIXES)).dropna().sort_values("funding", ascending=False))
    fix_orgs = {f: (orgs[orgs["fix"] == f].sort_values("funding", ascending=False).head(TOP_N)
                    .assign(**{"funding ($M)": lambda t: (t["funding"] / 1e6).round(0).astype(int).map("{:,}".format),
                               "website on file": lambda t: t["Website"].fillna("none")})
                    [["Organization", "website on file", "funding ($M)", "matched on"]])
                for f in fixes.index}
    # the single organization needing a fix with the most funding, and the largest group without it
    top_org = orgs[orgs["fix"] != ""].sort_values("funding", ascending=False).iloc[0]
    without_top = orgs[(orgs["fix"] != "") & (orgs["uid"] != top_org["uid"])]
    fixes_without_top = without_top.groupby("fix")["funding"].sum().sort_values(ascending=False)
    next_group = ""
    if len(fixes_without_top):
        next_fix = fixes_without_top.index[0]
        next_group = (f" Without it, the largest group is \"{FIXES[next_fix].split(':')[0].lower()}\" "
                      f"({(without_top['fix'] == next_fix).sum():,} organizations, "
                      f"${fixes_without_top.iloc[0] / 1e9:,.1f}B).")
    fix_rows = [fold_labels("g-fix", ["what would give them lines of work from their website", "organizations",
                                      "funding ($B)"])]
    for f, r in fixes.iterrows():
        fix_rows.append(fold("g-fix", [f"<b>{FIXES[f]}</b>", f"{int(r['organizations']):,}", f"{r['funding'] / 1e9:,.2f}"],
                             f"<p class='sub'>The {min(TOP_N, int(r['organizations']))} with the most funding.</p>"
                             + html_table(fix_orgs[f])))
    html = [heading,
            f"<p>The {n_no_web:,} organizations with no lines of work from their own website, by what would give them "
            "some. Each is listed once. Click a row to see its organizations with the most funding.</p>",
            *fix_rows]
    site_word = top_org["Website"] if pd.notna(top_org["Website"]) else "none"
    sentence = (
        f"<b>The biggest single fix:</b> {top_org['Organization']} (${top_org['funding'] / 1e9:,.1f}B of funding). "
        + FIX_SENTENCE[top_org["fix"]].format(site=site_word) + next_group)
    return html, sentence


def other_websites(orgs: pd.DataFrame) -> tuple[list[str], str]:
    """Websites the extraction judged to be another organization's. Also returns the summary sentence."""
    flagged = orgs[orgs["site_match"] == "no"].sort_values("funding", ascending=False)
    n_unclear = int((orgs["site_match"] == "unclear").sum())
    flagged_with_lines = int((flagged["text_status"] == "lines of work from description").sum())
    flagged_table = flagged.assign(**{"funding ($M)": lambda t: (t["funding"] / 1e6).round(1),
                                      "why (the extraction's note)": lambda t: t["site_match_evidence"]})[
        ["Organization", "Website", "funding ($M)", "matched on", "why (the extraction's note)"]]
    html = [
        f"<h2 id='sites'>Websites that aren't the organization's own: {len(flagged)} flagged</h2>",
        "<p>The extraction checked each website against the organization's name and description. Rule used: "
        "a website it judged to be another organization's gives no lines of work, and the "
        "organization is matched on lines of work from its description instead, or on its description alone. "
        f"{len(flagged)} were judged another organization's; another {n_unclear:,} were unclear and keep their "
        "website text.</p>",
        f"<details><summary>All {len(flagged)}, largest first</summary>" + html_table(flagged_table) + "</details>"]
    sentence = (
        f"<b>Websites that aren't the organization's own:</b> the extraction flagged {len(flagged)} "
        f"(${flagged['funding'].sum() / 1e9:,.1f}B). Their website lines of work are left out, and "
        f"{flagged_with_lines} of them are matched on lines of work from their description instead.")
    return html, sentence


def paid_steps(record: dict, settings: MappingSettings, extraction_note: str) -> tuple[list[str], str]:
    """What each paid step cost in this run, from its record. Also returns the summary sentence."""
    heading = "<h2 id='cost'>Cost of the paid steps</h2>"
    steps = record.get("steps")
    if not steps:
        sentence = "<b>Cost.</b> This run's record holds no costs."
        return [heading, "<p>This run's record holds no costs.</p>"], sentence

    upper_levels = ", ".join(settings.levels[:-1])
    names = {"extraction": "Lines of work, read from each organization's text",
             "full_pass": f"Jev scores, full pass (every text against every {upper_levels} and "
                          f"{settings.checked_level})",
             "checker": f"Checker ({model_name(settings.checker_model)}: the {settings.checked_level}s with an "
                        "uncertain score)",
             "deep_pass": f"Jev scores, deep pass ({settings.deepest_level_plural} under likely "
                          f"{settings.checked_level}s)"}
    rows = []
    for step, name in names.items():
        if step not in steps:                       # only the extraction can be missing: no organization was new
            rows.append({"step": name, "requests": "", "answered by new calls": "",
                         "cost in this run ($)": extraction_note or "reused from an earlier extraction"})
            continue
        answers = steps[step]["answers_from"]
        rows.append({"step": name, "requests": f"{sum(answers.values()):,}",
                     "answered by new calls": f"{answers['new calls']:,}",
                     "cost in this run ($)": f"{steps[step]['spent_usd']:,.2f}"})
    total = sum(step["spent_usd"] for step in steps.values())
    html = [heading, "<p>What this run paid for. Answers stored by earlier runs are used again at no cost.</p>",
            html_table(pd.DataFrame(rows))]
    return html, f"<b>Cost.</b> The paid steps of this run cost ${total:,.2f} in all."


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------

def build_report(folder: Path, out_folder: Path, settings: MappingSettings, page: dict) -> Path:
    """
    Write Report 1 for one run.

    Parameters:
        folder: The run's folder.
        out_folder: Where the page goes.
        settings: The taxonomy's settings.
        page: The project's own words for this run: "taxonomy_version", and optionally "extraction_note" (shown
            as the extraction's cost when the run read no new text) and "progress_url".

    Returns:
        The page's path.
    """
    record = read_record(folder)
    orgs = read_table(folder, record["files"]["orgs"])
    units = read_table(folder, record["files"]["units"], ["unit_kind"])
    orgs["funding"] = orgs["Funding"].fillna(0)
    orgs["group"] = orgs["text_status"].map(TEXT_GROUPS)
    if orgs["group"].isna().any():
        raise ValueError(f"text_status values with no group: {sorted(orgs.loc[orgs['group'].isna(), 'text_status'].unique())}")
    total_usd = orgs["funding"].sum()

    # the sections, each with its sentence for the summary
    sources_html, by_group = text_sources(orgs)
    orgs["fix"] = fix_needed(orgs)
    orgs["matched on"] = matched_on(orgs)
    fixes_html, fixes_sentence = website_fixes(orgs)
    websites_html, websites_sentence = other_websites(orgs)
    cost_html, cost_sentence = paid_steps(record, settings, page.get("extraction_note", ""))
    web = by_group.loc[TEXT_GROUPS["lines of work from website"]]
    summary = [
        f"<b>Where the text comes from.</b> {100 * web['organizations'] / len(orgs):.1f}% of organizations "
        f"({100 * web['funding'] / total_usd:.1f}% of funding) are matched on lines of work from their own website. "
        f"The other {100 - 100 * web['organizations'] / len(orgs):.1f}% "
        f"({100 - 100 * web['funding'] / total_usd:.1f}% of funding) are matched on their short description, or on "
        "nothing.",
        fixes_sentence, websites_sentence, cost_sentence]

    n_lines = int((units["unit_kind"] == "line of work").sum())
    n_desc = int((units["unit_kind"] == "description").sum())
    title = f"Inputs check: {settings.taxonomy_name} mapping"
    html = [
        back_link(page.get("progress_url")),
        f"<h1>{title}</h1>",
        f"<p class='sub'>The text we match to the {settings.taxonomy_name} ({page['taxonomy_version']}): "
        f"{len(orgs):,} organizations and {len(units):,} texts ({n_lines:,} lines of work and {n_desc:,} "
        f"descriptions), about {len(units) / len(orgs):.1f} per organization.</p>",
        "<p class='toc'>On this page: <a href='#summary'>Summary</a> · <a href='#sources'>Where the text comes "
        "from</a> · <a href='#fixes'>What would add website text</a> · <a href='#sites'>Websites that aren't the "
        "organization's own</a> · <a href='#cost'>Cost</a></p>",
        "<div class='terms'><b>Words used on this page.</b><br><b>Line of work:</b> one kind of work an organization "
        "does, extracted by an AI model from its website text; each organization's short description also counts as "
        "one more text.<br><b>Short description:</b> the one-paragraph description in our organization data "
        "(Crunchbase, Candid). With no usable website, the lines of work are extracted from the description "
        "instead.<br><b>Funding:</b> each organization's total funding on record in Crunchbase and Candid; "
        f"${total_usd / 1e9:,.1f}B for all organizations.<br><b>Jev:</b> the scoring model that rates each text "
        "against each taxonomy entry.<br><b>Tokens:</b> the unit AI providers charge by, about three quarters of a "
        "word.</div>",
        "<h2 id='summary'>Summary</h2>", bullets(summary),
        *sources_html, *fixes_html, *websites_html, *cost_html,
        "<p class='sub' style='margin-top:28px'>Written by <code>inputs_report.py</code> (vdl-tools) from stored "
        "files; no AI calls.</p>"]
    search = (f"Inputs check for the {settings.taxonomy_name} mapping: where each organization's text comes from, what "
              "would add website text, websites that aren't the organization's own, and the cost of the paid steps.")
    return write_page(html, title, search, out_folder, PAGE_FILE, style=FOLD_STYLE + FIX_GRID, scripts=FOLD_JS)
