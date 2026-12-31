"""
Report 2, tuning: the method, and the six decisions behind it
=============================================================

The page follows the six decisions of an improvement run, in the same order as docs/TAXONOMY_MAPPING_ENGINE.md. Each has its own
section, which stays when the tuning goes on: why we looked, what we tried, where it stands. A result goes below the chart that
led to it and never replaces it. One table near the top lists every decision, with what it gains or costs.

The numbers come from the run's saved tables (tuning_measures.py measures them). The project types only the words: each
decision's status, who decided and when, and notes (``choices`` in ``build_report``). No paid calls.
"""

import math
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import axis_start, pick
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    BLUE,
    DARK_INK,
    GREY,
    HEADLINE_STYLE,
    PALE,
    TEXT_MEANING,
    WHITE_INK,
    back_link,
    key,
    more,
    percent,
    tiles,
    write_page,
    written_by,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import accuracy_charts, verdict
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.tuning_charts import (
    CHANGED_COLOR,
    DARK_BLUE,
    FIX_COLOR,
    LABELLER_COLOR,
    OTHER_COLOR,
    PLAIN_COLOR,
    RIGHT_COLOR,
    TUNING_STYLE,
    before_after,
    best_rules,
    mini_axis,
    paired_bars,
    range_rows,
    room_chart,
    scatter,
    share,
    tradeoff_rows,
    zone_bar,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.rule_search import (
    BAR_BOTH,
    BAR_ELSEWHERE,
    BAR_GAIN,
    BAR_LOSS,
    PLAIN,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.band_choice import SHARE_FOUND
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings
from vdl_tools.shared_tools.taxonomy_mapping.engine.tuning_measures import (
    CORE_FIRST,
    FREE_CUTOFF,
    JEV_ALONE,
    METHOD,
    NARROWEST,
    NO_MINOR,
    SAMPLE_TABLE,
    WITH_CHECK,
    read_tuning,
)

PAGE_FILE = "report2_tuning_report.html"

# The six decisions every tuning has, in this order. A project's own decisions come after them
#   children: list the deepest level's entries in the prompts?      levels: do the levels above need a checker?
#   scores:   which scores does the checker read, if any?           ask:    under which parents do we ask about the deepest level?
#   lines:    leave out some lines of work?                         keep:   which of the deepest level's entries do we keep?
STANDARD_CHOICES = ("children", "scores", "lines", "levels", "ask", "keep")
ADOPTED, TURNED_DOWN, OPEN, NOT_MEASURED = STATUSES = ("Adopted", "Turned down", "Open", "Not measured yet")

LITTLE = 2                                   # reading lower "finds little" if it adds fewer points of recall than this
CHECK_GETS = 1 / 3                           # the share of a perfect check's gain that a real one gets, as a rule of thumb
RIGHT, FOUND = "Of the matches made, how many are right", "Of the right matches, how many are found"
RULE_NAMES = {PLAIN: "Simple rule on Jev's scores", "tiers per level": "Cutoffs by level, with a fallback",
              "one cutoff": "One cutoff for every level", "a cutoff per level": "A cutoff for each level",
              "best child": "Cutoffs, plus the best child of each match",
              "several hints": "Cutoffs, plus entries several texts hint at"}
BAR_WORDS = (f"Our bar for a change: precision or recall up at least {BAR_GAIN} points with the other down no more than "
             f"{BAR_LOSS}, or both up by {BAR_BOTH} together. No other level may lose more than {BAR_ELSEWHERE}.")


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def value(table: pd.DataFrame, version: str, level: str, measure: str) -> float:
    """One precision or recall, in percent, from a saved table of rates."""
    return pick(table, version=version, level=level, measure=measure)["value"]


def names_of(levels: list[str]) -> str:
    """'Sub-Pillars and Pillars'."""
    return " and ".join(f"{level}s" for level in reversed(levels))


def points(number: float) -> str:
    """'about 1 point', 'about 4 points'."""
    return f"about {number:.0f} point{'' if round(number) == 1 else 's'}"


def status_html(choice: dict) -> str:
    """A decision's status, colored, and its short reason."""
    css = {ADOPTED: "done", OPEN: "open", NOT_MEASURED: "open"}.get(choice["status"], "")
    return f"<b class='{css}'>{choice['status']}.</b> {choice.get('short', '')}"


def where_it_stands(choice: dict) -> list[str]:
    """The last part of a decision's section: its status, who decided and when, and the project's note."""
    decided = f" ({choice['decided']})" if choice.get("decided") else ""
    return ["<h3>Where it stands</h3>", f"<p><b>{choice['status']}</b>{decided}. {choice.get('note', '')}</p>"]


def compare_versions(rates: pd.DataFrame, before: str, after: str, before_name: str, after_name: str,
                     settings: MappingSettings) -> list[str]:
    """Precision and recall of two versions at each level."""
    return accuracy_charts(rates[rates["version"] == after], rates[rates["version"] == before], before_name, after_name,
                           settings, titles=(f"{RIGHT} (precision)", f"{FOUND} (recall)"), tips=(before_name, after_name))


def at_top(tuning: dict, settings: MappingSettings) -> pd.DataFrame:
    """The measured bands with the method's top, by floor, with short names for the checked level's measures."""
    bands, sample = tuning["bands"], tuning[SAMPLE_TABLE].iloc[0]
    bands = bands.rename(columns={f"{settings.checked_level} {m}": m for m in ("precision", "recall")})
    bands = bands[bands["top"] == sample["high"]].set_index("floor", drop=False)
    if sample["low"] not in bands.index:
        raise ValueError(f"The band {sample['low']:g} to {sample['high']:g} is not one of the bands measured (band_choice.py)")
    return bands


# ---------------------------------------------------------------------------
# The top of the page: the method
# ---------------------------------------------------------------------------

def headline_tiles(tuning: dict, settings: MappingSettings) -> str:
    """The band, the gain over Jev alone, the rules without a checker that do as well, and the cost."""
    checked, rates, rules = settings.checked_level, tuning["method_rates"], tuning["rules"]
    bands, sample = at_top(tuning, settings), tuning[SAMPLE_TABLE].iloc[0]
    now = bands.loc[sample["low"]]
    before = {m: value(rates, JEV_ALONE, checked, m) for m in ("precision", "recall")}
    precision, recall = f"{checked} precision", f"{checked} recall"

    gain = min(now["precision"] - before["precision"], now["recall"] - before["recall"])
    gain_tile = (f"{int(gain)}+ points", "better precision and recall than Jev alone")
    if gain < 1:
        gain_tile = (f"{now['recall'] - before['recall']:+.0f} points", "of recall against Jev alone")
    as_good = int(((rules[precision] >= now["precision"]) & (rules[recall] >= now["recall"])).sum())
    # the best rule without a checker that finds about as many
    best = rules.loc[rules[recall] >= now["recall"] - 0.5, precision].max()
    lower = bands[bands["floor"] < sample["low"]]
    cost_below = ""
    if len(lower):
        next_down = lower.iloc[0]
        cost_below = (f"Starting at {next_down['floor']:g} costs ${next_down['usd'] - now['usd']:,.0f} more and finds "
                      f"{next_down['recall'] - now['recall']:.1f} points more")
    return tiles([
        (f"{sample['low']:g} to {sample['high']:g}", "the band of Jev scores for the LLM checker", "Reject below, accept above"),
        (*gain_tile, f"Precision {before['precision']:.0f}% to {now['precision']:.0f}%, "
                     f"recall {before['recall']:.0f}% to {now['recall']:.0f}%"),
        (f"{as_good:,} of {len(rules):,}", "rules without the checker do as well",
         f"At the same share found, the best is right {percent(best)} of the time"),
        (f"${now['usd']:,.0f}", "is what this range costs for all organizations", cost_below)])


def method_section(tuning: dict, status: str, settings: MappingSettings) -> list[str]:
    """What happens to each pair by Jev's score, and what the labeller read."""
    checked, sample = settings.checked_level, tuning[SAMPLE_TABLE].iloc[0]
    low, high, floor = sample["low"], sample["high"], sample["list_floor"]
    zones = tuning["method_zones"].set_index("zone")
    n_pairs, n_right = zones["pairs"].sum(), zones["right"].sum()
    shares = 100 * zones["pairs"] / n_pairs
    held = {zone: "under 0.1% of pairs" if part < 0.1 else f"{part:.1f}% of pairs" for zone, part in shares.items()}
    accepted_right = 100 * zones.loc["accept", "right"] / zones.loc["accept", "pairs"]
    return [
        f"<h2>{status}: Jev scores every pair, and the checker reads the unsure ones</h2>",
        f"<p>A pair is one text and one {checked}. Jev is a fast scoring model. The checker is an AI model that reads the "
        "text. Jev's score, from 0 to 1, decides what happens:</p>",
        "<h3>The mapping: who decides each pair</h3>",
        zone_bar([(0, low, GREY, DARK_INK, "Reject", held["reject"]),
                  (low, high, BLUE, WHITE_INK, "The checker reads the text and decides", held["check"]),
                  (high, 1, DARK_BLUE, WHITE_INK, "Accept", held["accept"])], [0, low, 0.5, high, 1]),
        f"<p>Pairs accepted without reading are right {accepted_right:.0f}% of the time. Rejecting the low scores loses "
        f"{100 * zones.loc['reject', 'right'] / n_right:.0f}% of the right pairs.</p>",
        f"<h3>The labeller: what it reads, on the {sample['n_orgs']} tuning organizations only</h3>",
        zone_bar([(0, floor, GREY, DARK_INK, "Not listed", ""),
                  (floor, 1, LABELLER_COLOR, DARK_INK, "Listed for the labeller to judge, without the scores",
                   f"{100 * sample['listed_pairs'] / n_pairs:.1f}% of pairs")], [0, floor, 0.5, 1], css="low"),
        "<p>The labeller reads more than the checker, so we can test any range. It also sees the whole taxonomy and can add "
        f"entries that are not listed: {sample['right_not_listed']} of the {n_right:,} right pairs came from below {floor:g}.</p>"]


# ---------------------------------------------------------------------------
# The table of decisions
# ---------------------------------------------------------------------------

def choices_table(tuning: dict, choices: dict, settings: MappingSettings) -> list[str]:
    """Every decision in one table: its two options, what the change gains or loses, its cost and its status."""
    checked, bands, sample = settings.checked_level, at_top(tuning, settings), tuning[SAMPLE_TABLE].iloc[0]
    low, high, now, start = sample["low"], sample["high"], bands.loc[sample["low"]], bands.iloc[0]
    rates, lines, deepest = tuning["method_rates"], tuning["lines_rates"], settings.deepest_level_plural

    # a check on another level: the numbers of its last trial or test
    results = choices["levels"].get("results", [])
    # every bar starts at the 10 below the lowest range in the table, so the differences show
    compared = [table[table["level"] == checked] for table in (rates, tuning["bands_rates"], lines)]
    if results:
        last = results[-1]["table"]
        trial = tuning[f"{last}_rates"]
        compared.append(trial[trial["level"] == tuning[f"{last}_facts"].iloc[0]["level"]])
    axis = axis_start(pd.concat(compared))

    def bars(table, before, after, level=checked):
        return [before_after(*[pick(table, version=version, level=level, measure=m) for version in (before, after)], axis)
                for m in ("precision", "recall")]

    level_row = ["Check another level too?", f"Only {checked}s", "The LLM checks another level too", "", "", ""]
    measured_note = f"All are measured on {checked}s, on the {sample['n_orgs']} organizations used for tuning."
    if results:
        facts = tuning[f"{last}_facts"].iloc[0]
        cost = f"${now['usd']:,.0f} &rarr; ${now['usd'] + facts['full_run_usd']:,.0f}" if "full_run_usd" in facts else ""
        level_row = [f"Check {facts['level']}s too?", f"Only {checked}s", f"The LLM checks {facts['level']}s too",
                     *bars(tuning[f"{last}_rates"], METHOD, WITH_CHECK, facts["level"]), cost]
        measured_note = (f"Decision 4 is measured on {facts['level']}s, on {facts['n_orgs']} organizations. The others are "
                         f"measured on {checked}s, on the {sample['n_orgs']} organizations used for tuning.")
    measured_note += (" The second row of decision 2 compares with the highest start we tried, not with an earlier run. Section 2 "
                      "shows every step in between.")
    ask_everywhere = (f"Under every {checked} Jev scores {settings.deep_pass_from:g} or more"
                      if settings.deep_pass_from is not None else f"Under every {checked} above a low Jev score")
    ask_matched = f"Under matched {checked}s only"
    ask = [ask_matched, ask_everywhere] if settings.deep_pass_from is None else [ask_everywhere, ask_matched]

    # one or more rows per decision, each: question, without, with, precision, recall, cost
    rows = {
        "children": [[f"List the {deepest} in the prompts?", "Not listed", "Listed for all three models", "", "", ""]],
        "scores": [[f"Which {checked} scores does the checker read?", "None: Jev alone", f"{low:g} to {high:g}",
                    *bars(rates, JEV_ALONE, METHOD), f"$0 &rarr; ${now['usd']:,.0f}"],
                   ["", f"{start['floor']:g} to {high:g}, the highest start tried", f"{low:g} to {high:g}",
                    *bars(tuning["bands_rates"], NARROWEST, METHOD), f"${start['usd']:,.0f} &rarr; ${now['usd']:,.0f}"]],
        "lines": [["Leave out some lines of work?", "All lines count", "Core lines first, others only if core lines match nothing",
                   *bars(lines, METHOD, CORE_FIRST), ""],
                  ["", "All lines count", "All but \"minor\" lines", *bars(lines, METHOD, NO_MINOR), ""]],
        "levels": [level_row],
        "ask": [[f"Which {deepest} do we ask about?", *ask, "", "", ""]],
        "keep": [[f"Which {deepest} do we keep?", f"Those Jev scores {settings.deepest_cutoff:g} or more",
                  "The checker reads the unsure ones", "", "", ""]],
        **{name: [[choice["question"], choice["without"], choice["with"], "", "", ""]]
           for name, choice in choices.items() if name not in STANDARD_CHOICES}}
    headings = ["Decision", "Without the change", "With the change", "Precision", "Recall", "Total checker cost, full run",
                "Where it stands"]
    html = "".join(f"<th>{heading}{mini_axis(axis) if heading in ('Precision', 'Recall') else ''}</th>" for heading in headings)
    html = f"<table class='t wide'><thead><tr>{html}</tr></thead><tbody>"
    for number, (name, decision_rows) in enumerate(rows.items(), start=1):
        for i, row in enumerate(decision_rows):
            # the second row of a decision is another comparison: it leaves out the question and the status
            first = f"{number}. {row[0]}" if i == 0 else f"<span class='sub'>{number}, second comparison</span>"
            cells = [first, *row[1:], status_html(choices[name]) if i == 0 else ""]
            # each cell carries its column's name, which a phone shows in place of the header row
            html += "<tr>" + "".join(f"<td data-h='{heading}'{' class=bars' if heading in ('Precision', 'Recall') else ''}>{cell}</td>"
                                     for heading, cell in zip(headings, cells)) + "</tr>"
    return ["<h2>Every decision at a glance</h2>",
            key([("Without the change", PALE, ""), ("With the change", CHANGED_COLOR, ""),
                 ("Line at the end of a bar: 95% range", "", ""), (f"Bars start at {axis:.0f}%, not 0", "", "")]),
            f"<div style='overflow-x:auto'>{html}</tbody></table></div>", f"<p>{measured_note}</p>"]


# ---------------------------------------------------------------------------
# Decision 1: list the deepest level's entries in the prompts
# ---------------------------------------------------------------------------

def children_section(choice: dict, settings: MappingSettings) -> list[str]:
    """What each model's prompt says about the children of a checked entry, and where the decision stands."""
    checked, deepest = settings.checked_level, settings.deepest_level_plural
    names = {"jev": "Jev", "labeller": "The labeller", "checker": "The checker"}
    words = {"left out": "doesn't see them", "examples": "sees them as examples", "complete list": "sees them as the complete list"}
    seen = ". ".join(f"{names[model]} {words[how]}" for model, how in settings.children_in_question.items())
    return [f"<h2>1. List the {deepest} in the prompts?</h2>",
            f"<p>A {checked}'s {deepest} show how wide it is, so listing them may find more. All three models should see the same: "
            f"then they judge the same thing. In this mapping: {seen}.</p>", *where_it_stands(choice)]


# ---------------------------------------------------------------------------
# Decision 2: which scores the checker reads. First, a checker or Jev alone
# ---------------------------------------------------------------------------

def bar_zone(now: dict, right: float) -> list[tuple]:
    """The corners (recall, precision) of the area that meets our bar against ``now``, up to a recall of ``right``."""
    r, p = now["recall"], now["precision"]
    both = BAR_BOTH - BAR_GAIN                          # with one up BAR_GAIN, how much the other needs for BAR_BOTH together
    return [(r - BAR_LOSS, 100), (r - BAR_LOSS, p + BAR_GAIN), (r + both, p + BAR_GAIN), (r + BAR_GAIN, p + both),
            (r + BAR_GAIN, p - BAR_LOSS), (right, p - BAR_LOSS), (right, 100)]


def checker_part(tuning: dict, status: str, settings: MappingSettings) -> list[str]:
    """Every option by precision and recall, and what the checker does to the levels above."""
    checked, rates, lines, rules = settings.checked_level, tuning["method_rates"], tuning["lines_rates"], tuning["rules"]
    bands, sample = at_top(tuning, settings), tuning[SAMPLE_TABLE].iloc[0]
    now = bands.loc[sample["low"]]
    best = best_rules(rules, f"{checked} precision", f"{checked} recall")
    best = best.rename(columns={f"{checked} precision": "precision", f"{checked} recall": "recall"})
    jev, core = ({m: value(table, version, checked, m) for m in ("precision", "recall")}
                 for table, version in ((rates, JEV_ALONE), (lines, CORE_FIRST)))
    as_good = ((rules[f"{checked} precision"] >= now["precision"]) & (rules[f"{checked} recall"] >= now["recall"])).any()
    named_dots = [
        (core["recall"], core["precision"], 14, OTHER_COLOR, f"{status} method, core lines of work first: "
         f"{core['precision']:.0f}% right, {core['recall']:.0f}% found", "<a class='wideonly'>Checker, </a>core lines first"),
        (jev["recall"], jev["precision"], 16, "#1d2330", f"Jev alone, simple rule: {jev['precision']:.0f}% right, "
         f"{jev['recall']:.0f}% found", "Jev alone, simple rule", "ring"),
        (now["recall"], now["precision"], 20, DARK_BLUE, f"{status}, checker reads Jev scores {now['floor']:g} to {now['top']:g}: "
         f"{now['precision']:.0f}% right, {now['recall']:.0f}% found", status, "above")]

    # rules without the checker that reach the bar at the checked level, on the organizations they were picked on
    up, found = rules[f"{checked} precision"] - jev["precision"], rules[f"{checked} recall"] - jev["recall"]
    n_reach = int((((up >= BAR_GAIN) & (found >= -BAR_LOSS)) | ((found >= BAR_GAIN) & (up >= -BAR_LOSS))
                   | ((up > 0) & (found > 0) & (up + found >= BAR_BOTH))).sum())
    n_held = int(tuning["rules_held_out"]["meets_bar"].sum())
    reach_words = (f" {n_reach:,} rules without the checker reach it here, on the organizations they were picked on. On other "
                   f"organizations, and counting the other levels, {n_held if n_held else 'none'} did." if n_reach else "")

    # the levels above the checked one: only a change larger than chance is called one
    above = settings.levels[:-1]
    recall = {level: pick(rates, version=METHOD, level=level, measure="recall") for level in above}
    all_rise = all(verdict(row) == "higher" for row in recall.values())
    moves = ", and ".join(f"{level} recall goes from {value(rates, JEV_ALONE, level, 'recall'):.0f}% to "
                          f"{recall[level]['value']:.0f}%" for level in reversed(above))
    changed = [f"{level} precision is {verdict(row)}" for level in above
               for row in [pick(rates, version=METHOD, level=level, measure="precision")] if verdict(row) != "no clear change"]
    precision_words = f"{'; '.join(changed)}." if changed else "Their precision doesn't clearly change."
    return [
        f"<h3>With the checker or without: {'some rules' if as_good else 'no rule'} without it "
        f"{'do' if as_good else 'does'} as well</h3>",
        "<p>Up and to the right is better. The green area is our bar: how far a change has to beat Jev alone."
        f"{reach_words}</p>",
        key([(f"With the checker (it reads Jev scores from the number shown up to {bands['top'].iloc[0]:g})",
              BLUE, "round"),
             (f"{status} method, but core lines of work first", OTHER_COLOR, "round"),
             (f"The best of {len(rules):,} rules without it", "#999", "")]),
        scatter(best, bands, named_dots, zone=bar_zone(jev, 100)),
        f"<p><b>Orange against {status}:</b> same checker, same band. {status} counts all of an organization's lines of work. "
        "Orange counts the core ones, and the others only if the core ones match nothing. Its matches are right "
        f"{core['precision']:.0f}% of the time against {now['precision']:.0f}%, and it finds {core['recall']:.0f}% against "
        f"{now['recall']:.0f}%.</p>",
        f"<h3>{f'It also finds more {names_of(above)}' if all_rise else f'What it does to {names_of(above)}'}</h3>",
        f"<p>Each {checked} the checker accepts brings its parents. {moves}. {precision_words}</p>",
        *compare_versions(rates, JEV_ALONE, METHOD, "Jev alone, simple rule", status, settings)]


def rules_detail(tuning: dict, status: str, settings: MappingSettings) -> str:
    """How each kind of rule without a checker does on organizations it was not picked on."""
    precision, recall = f"{settings.checked_level} precision", f"{settings.checked_level} recall"
    held, picks, n_orgs = tuning["rules_held_out"], tuning["bands_picks"], tuning[SAMPLE_TABLE].iloc[0]["n_orgs"]
    held = held[held["goal"] == "best F1"]
    n_meet = int(held["meets_bar"].sum())
    rows = [("With the checker", True, share(picks[precision].mean()), share(picks[recall].mean())),
            *[(RULE_NAMES[r["family"]], False, share(r[precision]), share(r[recall])) for _, r in held.iterrows()]]
    return more("Decision 2: rules without the checker", [
        "<p>Each kind of rule was tuned on half the organizations for the best balance, and measured on the other half, "
        f"{len(picks)} times. The checker's band was picked and measured the same way. "
        f"{'None' if n_meet == 0 else n_meet} of the other rules {'meets' if n_meet <= 1 else 'meet'} the bar. The gray line in "
        f"the chart is kinder to these rules: it shows the best of them on the same {n_orgs} organizations they were picked "
        f"on.</p><p>{BAR_WORDS}</p>", paired_bars("Rule", RIGHT, FOUND, rows, names=True)])


# ---------------------------------------------------------------------------
# Decision 2, second part: the lowest and highest score it reads
# ---------------------------------------------------------------------------

def scores_section(tuning: dict, status: str, choice: dict, settings: MappingSettings) -> list[str]:
    """The checker against Jev alone, then what each lowest score finds and costs, and each score to accept from."""
    checked, bands, sample = settings.checked_level, at_top(tuning, settings), tuning[SAMPLE_TABLE].iloc[0]
    low, high = sample["low"], sample["high"]
    now, lowest = bands.loc[low], bands.iloc[-1]
    heading = f"2. Which {checked} scores the checker reads"
    if lowest["floor"] < low and lowest["recall"] - now["recall"] < LITTLE:
        heading += f": below {low:g} costs more and finds little"
    rows = [(f"{floor:g}", status.lower() if floor == low else "", r["recall"], r["precision"], r["usd"])
            for floor, r in bands.iterrows()]
    # the other end: every score to accept from, with the lowest score fixed. A top above 1 means everything is read.
    tops = tuning["bands"].rename(columns={f"{checked} {m}": m for m in ("precision", "recall")})
    tops = tops[tops["floor"] == low].sort_values("top").set_index("top", drop=False)
    top_rows = [(f"{top:g}" if top <= 1 else "never", status.lower() if top == high else "", r["recall"], r["precision"], r["usd"])
                for top, r in tops.iterrows()]
    earlier, never = tops[tops["top"] < high].iloc[-1], tops.iloc[-1]
    # both charts share their scales. The axis starts at the 10 below the lowest share, with 10 more so its number fits
    both = pd.concat([bands, tops])
    start, most = max(math.floor(both[["precision", "recall"]].min().min() / 10) * 10 - 10, 0), both["usd"].max()
    first = bands.iloc[0]
    return [f"<h2>{heading}</h2>",
            *checker_part(tuning, status, settings),
            "<h3>What each range of scores finds and costs</h3>",
            f"<p>This is only about {checked}s, the one level the checker reads. The share of {checked} matches that "
            f"are right goes from {first['precision']:.1f}% when it reads from {first['floor']:g}, to {now['precision']:.1f}% "
            f"from {low:g} and {lowest['precision']:.1f}% from {lowest['floor']:g}. The share of right matches found goes from "
            f"{first['recall']:.1f}% to {now['recall']:.1f}% and {lowest['recall']:.1f}%. Both are on one scale, from {start}% to "
            "100%. The cost bars start at 0.</p>",
            key([(f"Right {checked} matches found", OTHER_COLOR, "round"),
                 (f"{checked} matches made that are right", BLUE, "round")]),
            f"<h3>Where it starts reading, up to {high:g}</h3>",
            tradeoff_rows("Reads from", "Checker cost, all organizations", rows, start, most),
            f"<h3>Where it stops reading and accepts, from {low:g}</h3>",
            "<p>Our rule takes the one that finds the most right matches without clearly losing precision: "
            f"{tuning['bands_suggested'].iloc[0]['top']:g}. Accepting from {earlier['top']:g} gives {earlier['precision']:.1f}% right and {earlier['recall']:.1f}% found, against "
            f"{now['precision']:.1f}% and {now['recall']:.1f}% from {high:g}. Never accepting unread: {never['precision']:.1f}% and "
            f"{never['recall']:.1f}%, for ${never['usd'] - now['usd']:,.0f} more.</p>",
            tradeoff_rows("Accepts from", "Checker cost, all organizations", top_rows, start, most),
            *where_it_stands(choice)]


def band_detail(tuning: dict, settings: MappingSettings) -> str:
    """How the band was chosen, what each step down adds, and what each top gives."""
    checked, sample, steps = settings.checked_level, tuning[SAMPLE_TABLE].iloc[0], tuning["bands_steps"]
    low, high, bands, picks = sample["low"], sample["high"], tuning["bands"], tuning["bands_picks"]
    precision, recall = f"{checked} precision", f"{checked} recall"
    rule_pick = tuning["bands_suggested"].iloc[0]
    highest, lowest = bands["floor"].max(), bands["floor"].min()
    differs = (rule_pick["floor"], rule_pick["top"]) != (low, high)

    longest = max((steps["extra_right"] + steps["extra_wrong"]).max(), 1)
    step_rows = []
    for r in steps.itertuples():
        added = [(80 * r.extra_right / longest, str(r.extra_right), RIGHT_COLOR),
                 (80 * r.extra_wrong / longest, str(r.extra_wrong), FIX_COLOR)]
        each = "" if pd.isna(r.usd_per_right) else f", ${r.usd_per_right:.2f} each"
        step_rows.append((f"{r.from_floor:g} to {r.floor:g}", r.floor == low, added,
                          [(100 * r.share_found, f"{100 * r.share_found:.0f}%{each}", "")]))
    return more("Decision 2: how the range was chosen", [
        "<p>The top is the one that finds the most, among those whose share of right matches is not clearly below the best. "
        f"The bottom is the highest one that finds {100 * SHARE_FOUND:.0f}% of the extra right matches: those found when reading "
        f"from {lowest:g} and missed when reading from {highest:g}. On all {sample['n_orgs']} organizations this gives "
        f"{rule_pick['floor']:g} to {rule_pick['top']:g}." + (f" The range in use is {low:g} to {high:g}." if differs else "") + "</p>",
        f"<p>We also chose the range on {len(picks)} random halves of the organizations and measured each on the other half. "
        f"{(picks['floor'] == low).sum()} of the {len(picks)} picked {low:g} as the bottom. For the top, "
        f"{' and '.join(f'{n} picked {top:g}' for top, n in picks['top'].value_counts().sort_index().items())}. On average {picks[precision].mean():.1f}% "
        f"of matches were right and {picks[recall].mean():.1f}% were found. Against Jev alone this "
        f"{'meets' if rule_pick['meets_bar'] else 'does not meet'} our bar.</p>",
        "<h3>What each step down adds</h3>",
        key([("Right matches", RIGHT_COLOR, ""), ("Wrong matches", FIX_COLOR, "")]),
        paired_bars("Step", "Matches each step adds", "Share of the extra right matches found so far, and what each new one cost",
                    step_rows),
        f"<p>The last two steps rest on only {steps['extra_right'].iloc[-2]} and {steps['extra_right'].iloc[-1]} right matches, so "
        "their costs are rough.</p>"])


# ---------------------------------------------------------------------------
# Decision 3: which lines of work count
# ---------------------------------------------------------------------------

def lines_section(tuning: dict, choice: dict, settings: MappingSettings) -> list[str]:
    """Core lines first, and leaving minor lines out."""
    lines, checked = tuning["lines"].set_index("version"), settings.checked_level
    dropped = [f"{name} drops {lines.loc[version, 'dropped']} {checked} matches, {lines.loc[version, 'dropped_right']} of them right."
               for version, name in ((CORE_FIRST, "Core lines first"), (NO_MINOR, "Leaving out minor lines"))]
    return ["<h2>3. Leave out some lines of work?</h2>",
            f"<p>{' '.join(dropped)} But today a match counts as right if any one text supports it, even a side activity, so these "
            "numbers can't show which matches are a main part of an organization's work.</p>", *where_it_stands(choice)]


def lines_detail(tuning: dict, settings: MappingSettings) -> str:
    """Accuracy at each level, and coverage of all organizations, for decision 3."""
    rates, lines, checked = tuning["lines_rates"], tuning["lines"].set_index("version"), settings.checked_level
    html = ["<h3>Core lines first: accuracy at each level</h3>",
            *compare_versions(rates, METHOD, CORE_FIRST, "All lines count", "Core lines first", settings)]
    if "matched" in lines:                              # the checker has read every organization
        now, core = lines.loc[METHOD], lines.loc[CORE_FIRST]
        rows = [(name, False, share(now[column]), share(core[column])) for name, column in (
            ("Organizations matched", "matched"), (f"Organizations that reach a {checked}", "reaching"),
            (f"Funding of organizations that reach a {checked}", "funding"))]
        html += ["<h3>Core lines first: how many organizations, and how deep</h3>",
                 paired_bars(f"All {now['n_orgs']:,.0f} organizations", "All lines count", "Core lines first", rows, names=True),
                 f"<p>Core lines first makes {core['n_matches']:,.0f} {checked} matches in all, against {now['n_matches']:,.0f} now.</p>"]
    html += ["<h3>Without minor lines: accuracy at each level</h3>",
             *compare_versions(rates, METHOD, NO_MINOR, "All lines count", "Without minor lines", settings)]
    return more("Decision 3 in full", html)


# ---------------------------------------------------------------------------
# Decision 4: a check on another level
# ---------------------------------------------------------------------------

def could_change(levels: pd.DataFrame, settings: MappingSettings) -> str:
    """What a check could change at each level that has none, in words."""
    parts = []
    for r in levels[levels["level"] != settings.checked_level].iloc[::-1].itertuples():
        recall, precision = (100 * CHECK_GETS * n / of for n, of in ((r.missed_in_band, r.right), (r.wrong_in_band, r.matched)))
        parts.append(f"<b>{r.level}s:</b> {points(recall)} of recall and {precision:.0f} of precision.")
    return f"<p>A real check fixes about a third of the orange. {' '.join(parts)}</p>"


def result_words(rates: pd.DataFrame, facts: pd.Series) -> str:
    """One trial or test of a check, in words."""
    moves = []
    for measure in ("precision", "recall"):
        row = pick(rates, version=WITH_CHECK, level=facts["level"], measure=measure)
        moves.append(f"{measure} {row['change']:+.1f} ({row['change_lo']:+.1f} to {row['change_hi']:+.1f})")
    return f"<b>{'Meets' if facts['check_meets_bar'] else 'Does not meet'} our bar.</b> Against today: {', '.join(moves)}."


def result_charts(tuning: dict, results: list[dict], settings: MappingSettings) -> list[str]:
    """Each trial and test of a check against today's method and every free cutoff, side by side on the same axes."""
    level, checked = tuning[f"{results[0]['table']}_facts"].iloc[0]["level"], settings.checked_level
    # the axes hold every option of every chart
    everything = pd.concat([tuning[f"{result['table']}_curve"] for result in results] + [pd.DataFrame(
        [{m: value(tuning[f"{result['table']}_rates"], JEV_ALONE, level, m) for m in ("precision", "recall")} for result in results])])
    left, bottom = (5 * (everything[m].min() // 5) for m in ("recall", "precision"))
    limits = (int(left), min(100, 5 * math.ceil(everything["recall"].max() / 5)), int(bottom))
    charts = ""
    for result in results:
        curve, rates, facts = (tuning[f"{result['table']}_{part}"] for part in ("curve", "rates", "facts"))
        facts = facts.iloc[0]
        free, check = curve[curve["option"] == FREE_CUTOFF].sort_values("recall"), curve[curve["option"] == WITH_CHECK]
        dots = []
        for version, name, size, color, style in ((JEV_ALONE, "No checks", 14, PLAIN_COLOR, "ring"),
                                                  (METHOD, f"Today: {checked} check only", 16, "#1d2330", "ring below today"),
                                                  (WITH_CHECK, f"{level} check too", 16, DARK_BLUE, "above")):
            precision, recall = (value(rates, version, level, m) for m in ("precision", "recall"))
            reads = f", Jev scores {facts['low']:g} to {facts['high']:g}" if version == WITH_CHECK else ""
            dots.append((recall, precision, size, color, f"{name}{reads}: {precision:.0f}% right, {recall:.0f}% found", name, style))
        now = {m: value(rates, METHOD, level, m) for m in ("precision", "recall")}
        charts += (f"<div><h3>{result['heading']}: {facts['n_orgs']} organizations</h3>"
                   f"{scatter(free, check.rename(columns={'start': 'floor'}).assign(top=facts['high']), dots, limits, bar_zone(now, limits[1]))}<p>{result_words(rates, facts)}</p></div>")

    free_meets = any(tuning[f"{result['table']}_facts"].iloc[0]["free_meets_bar"] for result in results)
    return ["<h3>What we found</h3>",
            f"<p>Today the LLM checks {checked}s only. We tried having it decide on the unsure {level}s too. The green area is our bar: "
            "how far a change has to beat today's dot.</p>",
            key([("Free instead: one Jev cutoff (numbers: the cutoff)", "#999", "round"),
                 (f"{level} check (it reads Jev scores from the number shown up to {facts['high']:g})", BLUE, "round")]),
            f"<div class='two'>{charts}</div>",
            f"<p>Changes are in points, with the 95% range in brackets. {'A' if free_meets else 'No'} free cutoff we tried meets our bar. {BAR_WORDS}</p>"]


def levels_section(tuning: dict, choice: dict, settings: MappingSettings) -> list[str]:
    """Why a check on another level was looked at, what its trials and tests found, and the decision."""
    results = choice.get("results", [])
    names = [f"{tuning[r['table'] + '_facts'].iloc[0]['level']}s" for r in results[:1]]
    heading = f"4. Check {names[0] if names else 'another level'} too"
    if choice.get("in_short"):
        heading += f": {choice['in_short']}"
    return [f"<h2>{heading}</h2>", f"<h3>{'Why we looked' if results else 'What a check could still change'}</h3>",
            could_change(tuning["levels"], settings), room_chart(tuning["levels"]),
            *(result_charts(tuning, results, settings) if results else []), *where_it_stands(choice)]


def result_rows(tuning: dict, results: list[dict], settings: MappingSettings) -> list[str]:
    """Each trial and test with its 95% ranges, next to one free cutoff."""
    # one scale for every trial and test, starting at the 10 below the lowest range
    level = tuning[f"{results[0]['table']}_facts"].iloc[0]["level"]
    rates = pd.concat([tuning[f"{result['table']}_rates"] for result in results])
    start = min(10 * (rates.loc[rates["level"] == level, "lo"].min() // 10), 90)
    html = ["<p class='key'>Dots: the result. Bars: its 95% range. \"Higher\" and \"lower\" compare with the first row, on "
            f"the same organizations, so two bars can overlap and still differ. The scale starts at {start:.0f}%.</p>"]
    for result in results:
        rates, facts = tuning[f"{result['table']}_rates"], tuning[f"{result['table']}_facts"].iloc[0]

        def side(version, measure):
            """One dot: its value, its range, and whether it moved against the method without the check."""
            row = pick(rates, version=version, level=level, measure=measure)
            return row["value"], row["lo"], row["hi"], "" if version == METHOD else verdict(row)
        rows = [(name, version == WITH_CHECK, side(version, "precision"), side(version, "recall"))
                for version, name in ((METHOD, f"{settings.checked_level} check only"),
                                      (FREE_CUTOFF, f"Free: only accept Jev scores of {facts['free_cutoff']:g} or more"),
                                      (WITH_CHECK, f"{level} check too, {facts['low']:g} to {facts['high']:g}"))]
        cost = f" On all organizations it would cost about ${facts['full_run_usd']:,.0f}." if "full_run_usd" in facts else ""
        html += [f"<h3>{result['heading']}</h3>", range_rows(f"{level}s", f"{RIGHT} (precision)", f"{FOUND} (recall)", rows, start),
                 f"<p>{facts['calls']:,} calls, ${facts['usd']:,.2f}. Wrong {level} matches go from {facts['wrong_now']} to "
                 f"{facts['wrong_with']}. The check removed {facts['removed']} matches, {facts['removed_right']} of them right, and "
                 f"added {facts['added']}, {facts['added_right']} of them right.{cost} {result.get('note', '')}</p>"]
    return html


def off_the_line(tuning: dict, results: list[dict], settings: MappingSettings) -> list[str]:
    """Why today's method is not one of the free cutoffs, and the matches it keeps after the checker rejected their source."""
    level, checked = tuning[f"{results[0]['table']}_facts"].iloc[0]["level"], settings.checked_level
    kept = []
    for result in results:
        facts, curve = tuning[f"{result['table']}_facts"].iloc[0], tuning[f"{result['table']}_curve"]
        free = curve[curve["option"] == FREE_CUTOFF].sort_values("recall")
        if facts["kept"]:
            line = np.interp(facts["no_kept_recall"], free["recall"], free["precision"])
            kept.append(f"<b>{result['heading']}:</b> {facts['kept']} matches, {facts['kept_right']} of them right. Without them the dot "
                        f"moves to {facts['no_kept_precision']:.1f}% right and {facts['no_kept_recall']:.1f}% found, where the line is "
                        f"at {line:.1f}% right.")
    return [f"<h3>Why &ldquo;{checked} check only&rdquo; is off the gray line</h3>",
            f"<p>The line uses one Jev cutoff for every {level}. Today's rule has three: {settings.main_cutoff:g} or more; "
            f"{settings.fallback_cutoff:g} if a text has nothing that high; {settings.child_cutoff:g} under a matched parent."
            + (f" It also keeps the {level} of a {checked} that Jev alone matched, even when the checker then rejects the {checked}. "
               f"{' '.join(kept)}" if kept else "") + "</p>"]


def levels_detail(tuning: dict, choice: dict, settings: MappingSettings) -> str:
    """The rule for trying a check on a level, and the full numbers of each trial."""
    results = choice.get("results", [])
    return more("Decision 4: the rule" + (", the ranges and the counts" if results else ""), [
        "<p><b>Suggested rule:</b> try a check on a level when a third of what it could fix, in precision or recall, is "
        f"{BAR_GAIN} points or more. Adopt it only if a trial meets our bar and beats a free change of cutoff, and a test on "
        "other organizations also meets the bar.</p>",
        *(result_rows(tuning, results, settings) + off_the_line(tuning, results, settings) if results else []),
        *[f"<p>{note}</p>" for note in choice.get("detail", [])]])


# ---------------------------------------------------------------------------
# Decisions 5 and 6: the deepest level
# ---------------------------------------------------------------------------

def ask_section(choice: dict, settings: MappingSettings) -> list[str]:
    """Under which parents Jev is asked about the deepest level, and where the decision stands."""
    checked, deepest = settings.checked_level, settings.deepest_level_plural
    where = (f"matched {checked}s only" if settings.deep_pass_from is None
             else f"every {checked} it scored {settings.deep_pass_from:g} or more")
    return [f"<h2>5. Which {deepest} do we ask about?</h2>",
            f"<p>Jev is asked about the {deepest} under {where}. Asking under matched {checked}s only adds depth. Asking more widely "
            f"could also find {checked}s we missed.</p>", *where_it_stands(choice)]


def keep_section(choice: dict, settings: MappingSettings) -> list[str]:
    """Which entries of the deepest level are kept, and where the decision stands."""
    checked, deepest = settings.checked_level, settings.deepest_level_plural
    return [f"<h2>6. Which {deepest} do we keep?</h2>",
            f"<p>Under a matched {checked}, we keep the {deepest} Jev scores {settings.deepest_cutoff:g} or more. The checker doesn't "
            "read them.</p>", *where_it_stands(choice)]


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------

def check_choices(tuning: dict, choices: dict, settings: MappingSettings) -> None:
    """Stop if a decision is missing or has an unknown status, or if the saved numbers are about another band."""
    missing = [name for name in STANDARD_CHOICES if name not in choices]
    if missing:
        raise ValueError(f"The project's decisions leave out {missing}")
    unknown = {name: choice["status"] for name, choice in choices.items() if choice["status"] not in STATUSES}
    if unknown:
        raise ValueError(f"A decision's status can be {STATUSES}, not {unknown}")
    sample = tuning[SAMPLE_TABLE].iloc[0]
    if (sample["low"], sample["high"]) != tuple(settings.check_band):
        raise ValueError(f"The saved numbers are about the band {sample['low']:g} to {sample['high']:g}, and the settings say "
                         f"{settings.check_band}. Measure the parts that depend on it again: method, bands, levels, lines")


def terms(sample: pd.Series) -> str:
    """The words the page uses."""
    return (f"<div class='terms'>{TEXT_MEANING}<b>Core, secondary, minor:</b> how central a line of work is to the organization, as "
            "judged when it was extracted. <b>Right:</b> the labeller said yes. This share is called precision. <b>Found:</b> the "
            "share of the labeller's yes answers that the method matches. This is called recall. "
            f"<b>Labeller:</b> {sample['labeller']}, instructions {sample['labeller_version']}. "
            f"<b>Checker:</b> {sample['checker']}, instructions {sample['checker_version']}. "
            "<b>Points:</b> percentage points (85% to 90% is 5 points).</div>")


def build_report(folder: Path, out_folder: Path, settings: MappingSettings, page: dict, choices: dict) -> Path:
    """
    Write Report 2 for one run, from the tables saved by tuning_measures.measure_tuning.

    Parameters:
        folder: The run's folder.
        out_folder: Where the page goes.
        settings: The taxonomy's settings.
        page: The project's own words for this run, all optional: "progress_url", and "tuning_note" (a sentence or two on what the
            numbers are based on).
        choices: The project's decisions: one dict for each of STANDARD_CHOICES, then any of its own. Each has
            status (one of STATUSES), and optionally decided (who and when), short (a few words for the table) and note.
            "levels" can also have in_short (the end of its heading), detail (paragraphs for the folded part) and results: one
            dict per trial or test, oldest first, with table (the name it was measured under), heading and note.
            A decision of the project's own also has question, without, with and text (its section, in HTML).

    Returns:
        The page's path.
    """
    tuning = read_tuning(folder)
    check_choices(tuning, choices, settings)
    sample = tuning[SAMPLE_TABLE].iloc[0]
    status = ADOPTED if choices["scores"]["status"] == ADOPTED else "Suggested"
    own = [(number, choice) for number, (name, choice) in enumerate(choices.items(), start=1) if name not in STANDARD_CHOICES]

    html = [
        back_link(page.get("progress_url")),
        f"<h1>{settings.project} Tuning Report: optimizing LLM calls</h1>",
        f"<p class='sub'>Tested on {sample['n_orgs']} organizations ({sample['n_texts']:,} texts) that an AI model, the labeller, "
        f"also matched. We treat its answers as right. {page.get('tuning_note', '')}</p>",
        headline_tiles(tuning, settings),
        *method_section(tuning, status, settings),
        *choices_table(tuning, choices, settings),
        *children_section(choices["children"], settings),
        *scores_section(tuning, status, choices["scores"], settings),
        *lines_section(tuning, choices["lines"], settings),
        *levels_section(tuning, choices["levels"], settings),
        *ask_section(choices["ask"], settings),
        *keep_section(choices["keep"], settings),
        *[part for number, choice in own
          for part in (f"<h2>{number}. {choice['question']}</h2>", choice["text"], *where_it_stands(choice))],
        "<h2>More detail</h2>",
        more("Words used here", [terms(sample)]),
        rules_detail(tuning, status, settings),
        band_detail(tuning, settings),
        lines_detail(tuning, settings),
        levels_detail(tuning, choices["levels"], settings),
        "<p class='sub'>The mistakes that remain, and their causes, are in Reports 3 and 4.</p>",
        written_by("tuning_report.py")]
    search = (f"Tuning report for the {settings.taxonomy_name} mapping: the method, the six decisions behind it, and what "
              "each one gains or costs.")
    return write_page(html, f"{settings.project} Tuning Report", search, out_folder, PAGE_FILE,
                      style=HEADLINE_STYLE + TUNING_STYLE)
