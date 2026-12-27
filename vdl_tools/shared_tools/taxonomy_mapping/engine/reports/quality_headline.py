"""
The top of Report 3: the results that matter, at a glance
=========================================================

Four large numbers, then accuracy, coverage and the main reasons for mistakes, each with one chart. The words
follow the numbers: a heading never claims a change that the test can't tell from chance.

The charts are plain HTML bars and dots, so they fit any screen. Percentages are whole numbers, because most
of them have a range of several points; the folded sections below keep a decimal.
"""

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import (
    BY_COUNT,
    BY_FUNDING,
    axis_start,
    pick,
    shares,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    BLUE,
    DARK_INK,
    WHITE_INK,
    bar_row,
    key,
    percent,
    stacked_bar,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_charts import DEPTH_COLORS
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

OLD_COLOR, NEW_COLOR = "#777", BLUE
WRONG_COLOR, MISSED_COLOR = "#eb6834", BLUE
N_REASONS = 3              # reasons for mistakes with a bar of their own; the others share one


# ---------------------------------------------------------------------------
# Words
# ---------------------------------------------------------------------------

def verdict(row: pd.Series) -> str:
    """Whether one row of ``measures.rates`` moved by more than chance: its paired change's range excludes zero."""
    if row["change_lo"] > 0:
        return "higher"
    return "lower" if row["change_hi"] < 0 else "no clear change"


# ---------------------------------------------------------------------------
# Accuracy
# ---------------------------------------------------------------------------

def accuracy_words(new: pd.DataFrame, old: pd.DataFrame, old_time: str, new_time: str,
                   settings: MappingSettings) -> tuple[str, str]:
    """The accuracy section's heading and its sentences, for a mapping compared with an earlier one."""
    checked = settings.checked_level
    now, before = pick(new, level=checked, measure="recall"), pick(old, level=checked, measure="recall")
    found = {"higher": "more matches found", "lower": "fewer matches found",
             "no clear change": "no clear change in matches found"}[verdict(now)]
    if verdict(now) == "higher" and now["value"] >= 2 * before["value"]:
        found = "far more matches found"

    # how often matches are right: always the checked level, and any other level with a clear change
    sentences = []
    for level in [checked, *settings.levels[:-1]]:
        row = pick(new, level=level, measure="precision")
        if verdict(row) != "no clear change":
            word = "more" if verdict(row) == "higher" else "less"
            sentences.append(f"{level}s are right {word} often: "
                             f"{percent(pick(old, level=level, measure='precision')['value'])} in {old_time}, "
                             f"{percent(row['value'])} in {new_time}.")
        elif level == checked:
            sentences.append(f"{level}s are about as often right as in {old_time}.")
    return f"Accuracy: {found}", " ".join(sentences)


def accuracy_chart(new: pd.DataFrame, old: pd.DataFrame | None, measure: str, title: str, settings: MappingSettings,
                   tips: tuple[str, str]) -> str:
    """One measure at each level: a dot with its 95% range, below the earlier one's if there is one. ``tips``: hover names."""
    rows = new[new["measure"] == measure]
    both = rows if old is None else pd.concat([rows, old[old["measure"] == measure]])
    # the axis starts at the 10 below the lowest range, so the ranges are wide enough to see
    lowest = both[["lo", "value"]].min().min()
    start = 0.0 if pd.isna(lowest) else min(axis_start(both), 90.0)

    def place(value):
        """Where a value sits on the axis, in percent of its width."""
        return 100 * (value - start) / (100 - start)

    def dot(row, name, color, css):
        if pd.isna(row["value"]):
            return ""
        tip = f"{name}: {row['value']:.0f}% (95% range {row['lo']:.0f} to {row['hi']:.0f})"
        return (f"<i class='range {css}' style='left:{place(row['lo']):.1f}%;width:{place(row['hi']) - place(row['lo']):.1f}%;"
                f"background:{color}'></i><i class='dot {css}' data-tip='{tip}' style='left:{place(row['value']):.1f}%"
                + ("" if css else f";background:{color}") + "'></i>")
    html = f"<div><h3>{title}</h3>"
    for level in settings.levels:
        row = pick(rows, level=level)
        dots, words = dot(row, tips[1], NEW_COLOR, ""), f"<b>{percent(row['value'])}</b>"
        if old is not None:
            before = pick(old, level=level, measure=measure)
            dots = dot(before, tips[0], OLD_COLOR, "old") + dots
            words = (f"{percent(before['value']).rstrip('%')} &rarr; {words}"
                     f"<small class='{verdict(row).split()[0]}'>{verdict(row)}</small>")
        html += f"<div class='row'><span>{level}s</span><div class='track'>{dots}</div><span>{words}</span></div>"
    return html + (f"<div class='row axis'><span></span><div class='track'><s style='left:0'>{start:.0f}%</s>"
                   f"<s style='left:50%'>{(start + 100) / 2:.0f}%</s><s style='left:100%'>100%</s></div><span></span></div></div>")


def accuracy_charts(new: pd.DataFrame, old: pd.DataFrame | None, old_name: str, new_name: str, settings: MappingSettings,
                    titles: tuple[str, str] = ("Of the matches made, how many are right",
                                               "Of the right matches, how many are found"),
                    tips: tuple[str, str] = ("Before", "This mapping")) -> list[str]:
    """
    Precision and recall at each level side by side, with their key.

    Parameters:
        new: Rows of ``measures.rates_by_level`` for one version.
        old, old_name, new_name: The version it is compared with, and both names for the key; None and "" without one.
        settings: The taxonomy's settings.
        titles: The headings of the two charts.
        tips: What the hover text calls the old and the new version.
    """
    items = [("Bars: 95% range", "", ""),
             ("Each chart has its own scale, starting at the 10 below its lowest range", "", "")]
    if old is not None:
        items = [(old_name, "#fff", "ring"), (new_name, NEW_COLOR, "round"), *items,
                 ("\"Higher\" and \"lower\" test the change on the same organizations, so two bars can overlap a "
                  "little and still differ", "", "")]
    return [key(items), "<div class='two'>",
            accuracy_chart(new, old, "precision", titles[0], settings, tips),
            accuracy_chart(new, old, "recall", titles[1], settings, tips), "</div>"]


# ---------------------------------------------------------------------------
# Coverage
# ---------------------------------------------------------------------------

def coverage_charts(bars: list[tuple[str, pd.Series, pd.Series]], outcomes: list[str]) -> list[str]:
    """
    How deep organizations get, by number and by funding.

    Parameters:
        bars: (name, each organization's deepest level, each organization's funding), one per bar.
        outcomes: From measures.depth_outcomes, deepest first.
    """
    colors = dict(zip(outcomes, DEPTH_COLORS))
    html = [key([(outcome, color, "") for outcome, color in colors.items()]), "<div class='two'>"]
    for weight, title in ((BY_COUNT, "Share of organizations"), (BY_FUNDING, "Share of funding")):
        html.append(f"<div><h3>{title}</h3>")
        for name, outcome, funding in bars:
            table = shares(outcome, outcomes, funding)
            table = table[table["weight"] == weight]
            parts = [(f"{name}: {r.outcome}, {100 * r.share:.1f}%", 100 * r.share,
                      percent(100 * r.share) if r.share >= 0.05 else "", colors[r.outcome],
                      WHITE_INK if r.outcome == outcomes[0] else DARK_INK) for r in table.itertuples()]
            html.append(f"<div class='row wide'><span>{name}</span>{stacked_bar(parts)}</div>")
        html.append("</div>")
    return html + ["</div>"]


# ---------------------------------------------------------------------------
# Mistakes
# ---------------------------------------------------------------------------

def mistakes_overview(mistakes: pd.DataFrame, groups: pd.DataFrame, settings: MappingSettings) -> list[str]:
    """
    The largest reasons for wrong and missed matches, each with its fix, and the other reasons together.

    Parameters:
        mistakes: From error_groups.find_mistakes.
        groups: From error_groups.mistake_groups.
    """
    checked = settings.checked_level
    if mistakes.empty:
        return ["<h2>Mistakes: none in the test sample</h2>"]
    counts = pd.crosstab(mistakes["group"], mistakes["kind"]).reindex(columns=["wrong", "missed"], fill_value=0)
    counts = counts.loc[counts.sum(axis=1).sort_values(ascending=False, kind="stable").index]
    # one leftover reason needs no "everything else"
    n_shown = N_REASONS if len(counts) > N_REASONS + 1 else len(counts)
    rows = [(groups.loc[group, "in short"], f"Fix: {groups.loc[group, 'fix in short']}", *counts.loc[group])
            for group in counts.index[:n_shown]]
    rest = counts.iloc[n_shown:]
    if len(rest):
        names = "; ".join(f"{groups.loc[group, 'in short']} ({n})" for group, n in rest.sum(axis=1).items())
        rows.append(("Everything else", names, *rest.sum()))

    n_wrong, n_missed = counts.sum()
    longest = max(wrong + missed for *_, wrong, missed in rows)
    heading = "Mistakes: why they happen"
    if len(rest):
        heading = f"Mistakes: three reasons explain {percent(100 * counts.iloc[:n_shown].sum().sum() / len(mistakes))}"
    html = [f"<h2>{heading}</h2>", f"<p>The test found {n_wrong} wrong and {n_missed} missed {checked} matches.</p>",
            key([("Wrong match", WRONG_COLOR, ""), ("Missed match", MISSED_COLOR, "")])]
    for name, below, wrong, missed in rows:
        parts = [(f"{wrong} wrong", 100 * wrong / longest, str(wrong), WRONG_COLOR, DARK_INK),
                 (f"{missed} missed", 100 * missed / longest, str(missed), MISSED_COLOR, WHITE_INK)]
        html.append(bar_row(name, below, parts))
    return html
