"""
Report 2, tuning: the method, and every choice that led to it
=============================================================

The page follows the choices of the tuning (tuning_measures.py measures them). Each has a number and its own section, which
stays when the tuning goes on: why we looked, what we tried, where it stands. A result goes below the chart that led to it and
never replaces it. One table near the top lists every choice, with what it gains or costs.

The numbers come from the run's saved tables. The project types only the words: each choice's status, who decided and when,
and notes (``choices`` in ``build_report``). No paid calls.
"""

from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import pick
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
    paired_bars,
    range_rows,
    room_chart,
    scatter,
    share,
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
    NO_MINOR,
    SAMPLE_TABLE,
    WITH_CHECK,
    read_tuning,
)

PAGE_FILE = "report2_tuning_report.html"

# The choices every tuning has, in this order. A project's own choices come after them
STANDARD_CHOICES = ("checker", "band", "levels", "core lines", "minor lines", "deepest")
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
    """A choice's status, colored, and its short reason."""
    css = {ADOPTED: "done", OPEN: "open", NOT_MEASURED: "open"}.get(choice["status"], "")
    return f"<b class='{css}'>{choice['status']}.</b> {choice.get('short', '')}"


def where_it_stands(choice: dict) -> list[str]:
    """The last part of a choice's section: its status, who decided and when, and the project's note."""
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
# The table of choices
# ---------------------------------------------------------------------------

def choices_table(tuning: dict, choices: dict, settings: MappingSettings) -> list[str]:
    """Every choice in one table: its two options, what the change gains or loses, its cost and its status."""
    checked, bands, sample = settings.checked_level, at_top(tuning, settings), tuning[SAMPLE_TABLE].iloc[0]
    low, high, now, start = sample["low"], sample["high"], bands.loc[sample["low"]], bands.iloc[0]
    rates, lines, deepest = tuning["method_rates"], tuning["lines_rates"], settings.deepest_level_plural

    def bars(table, before, after, level=checked):
        return [before_after(value(table, before, level, m), value(table, after, level, m)) for m in ("precision", "recall")]

    # a check on another level: the numbers of its last trial or test
    results = choices["levels"].get("results", [])
    level_row = ["Check another level too?", f"Only {checked}s", "Another level gets its own check", "", "", ""]
    measured_note = f"All are measured on {checked}s, on the {sample['n_orgs']} organizations used for tuning."
    if results:
        last = results[-1]["table"]
        facts = tuning[f"{last}_facts"].iloc[0]
        cost = f"${now['usd']:,.0f} &rarr; ${now['usd'] + facts['full_run_usd']:,.0f}" if "full_run_usd" in facts else ""
        level_row = [f"Check {facts['level']}s too?", f"Only {checked}s", f"{facts['level']}s get their own check",
                     *bars(tuning[f"{last}_rates"], METHOD, WITH_CHECK, facts["level"]), cost]
        measured_note = (f"Choice 3 is measured on {facts['level']}s, on {facts['n_orgs']} organizations. The others are "
                         f"measured on {checked}s, on the {sample['n_orgs']} organizations used for tuning.")
    ask_everywhere = (f"Under every {checked} Jev scores {settings.deep_pass_from:g} or more"
                      if settings.deep_pass_from is not None else f"Under every {checked} above a low Jev score")
    ask_matched = f"Under matched {checked}s only"
    ask = [ask_matched, ask_everywhere] if settings.deep_pass_from is None else [ask_everywhere, ask_matched]
    rows = {
        "checker": [f"Check {checked}s with an LLM?", "Jev alone", f"Checker on the unsure {checked}s",
                    *bars(rates, JEV_ALONE, METHOD), f"$0 &rarr; ${now['usd']:,.0f}"],
        "band": [f"Which {checked} scores should it read?", f"{start['floor']:g} to {high:g}", f"{low:g} to {high:g}",
                 *[before_after(start[m], now[m]) for m in ("precision", "recall")], f"${start['usd']:,.0f} &rarr; ${now['usd']:,.0f}"],
        "levels": level_row,
        "core lines": ["Which lines of work count?", "All of them", "Core lines first, others only if core lines match nothing",
                       *bars(lines, METHOD, CORE_FIRST), ""],
        "minor lines": ["Count \"minor\" lines?", "Yes", "No", *bars(lines, METHOD, NO_MINOR), ""],
        "deepest": [f"Where do we ask about {deepest}?", *ask, "", "", ""],
        **{name: [choice["question"], choice["without"], choice["with"], "", "", ""]
           for name, choice in choices.items() if name not in STANDARD_CHOICES}}
    headings = ["Choice", "Without the change", "With the change", "Precision", "Recall", "Total checker cost, full run",
                "Where it stands"]
    html = "".join(f"<th>{heading}</th>" for heading in headings)
    html = f"<table class='t wide'><thead><tr>{html}</tr></thead><tbody>"
    for number, (name, row) in enumerate(rows.items(), start=1):
        cells = [f"{number}. {row[0]}", *row[1:], status_html(choices[name])]
        # each cell carries its column's name, which a phone shows in place of the header row
        html += "<tr>" + "".join(f"<td data-h='{heading}'{' class=bars' if heading in ('Precision', 'Recall') else ''}>{cell}</td>"
                                 for heading, cell in zip(headings, cells)) + "</tr>"
    return ["<h2>Every choice at a glance</h2>",
            key([("Without the change", PALE, ""), ("With the change", CHANGED_COLOR, "")]),
            f"<div style='overflow-x:auto'>{html}</tbody></table></div>", f"<p>{measured_note}</p>"]


# ---------------------------------------------------------------------------
# Choice 1: a checker, or Jev alone
# ---------------------------------------------------------------------------

def checker_section(tuning: dict, status: str, choice: dict, settings: MappingSettings) -> list[str]:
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
        (jev["recall"], jev["precision"], 14, PLAIN_COLOR, f"Jev alone, simple rule: {jev['precision']:.0f}% right, "
         f"{jev['recall']:.0f}% found", "Jev alone, simple rule", "ring"),
        (now["recall"], now["precision"], 20, DARK_BLUE, f"{status}: {now['precision']:.0f}% right, {now['recall']:.0f}% found",
         status, "above")]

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
        f"<h2>1. Check {checked}s with an LLM: {'some rules' if as_good else 'no rule'} without it "
        f"{'do' if as_good else 'does'} as well</h2>",
        "<p>Up and to the right is better.</p>",
        key([(f"With the checker, reading from {bands['floor'].max():g} (left) down to {bands['floor'].min():g} (right)",
              BLUE, "round"),
             (f"{status} method, but core lines of work first", OTHER_COLOR, "round"),
             (f"The best of {len(rules):,} rules without it", "#999", "")]),
        scatter(best, bands, named_dots),
        f"<p><b>Orange against {status}:</b> same checker, same band. {status} counts all of an organization's lines of work. "
        "Orange counts the core ones, and the others only if the core ones match nothing. Its matches are right "
        f"{core['precision']:.0f}% of the time against {now['precision']:.0f}%, and it finds {core['recall']:.0f}% against "
        f"{now['recall']:.0f}%.</p>",
        f"<h3>{f'It also finds more {names_of(above)}' if all_rise else f'What it does to {names_of(above)}'}</h3>",
        f"<p>Each {checked} the checker accepts brings its parents. {moves}. {precision_words}</p>",
        *compare_versions(rates, JEV_ALONE, METHOD, "Jev alone, simple rule", status, settings),
        *where_it_stands(choice)]


def rules_detail(tuning: dict, status: str, settings: MappingSettings) -> str:
    """How each kind of rule without a checker does on organizations it was not picked on."""
    precision, recall = f"{settings.checked_level} precision", f"{settings.checked_level} recall"
    held, picks, n_orgs = tuning["rules_held_out"], tuning["bands_picks"], tuning[SAMPLE_TABLE].iloc[0]["n_orgs"]
    held = held[held["goal"] == "best F1"]
    n_meet = int(held["meets_bar"].sum())
    rows = [("With the checker", True, share(picks[precision].mean()), share(picks[recall].mean())),
            *[(RULE_NAMES[r["family"]], False, share(r[precision]), share(r[recall])) for _, r in held.iterrows()]]
    return more("Choice 1: rules without the checker", [
        "<p>Each kind of rule was tuned on half the organizations for the best balance, and measured on the other half, "
        f"{len(picks)} times. The checker's band was picked and measured the same way. "
        f"{'None' if n_meet == 0 else n_meet} of the other rules {'meets' if n_meet <= 1 else 'meet'} the bar. The gray line in "
        f"the chart is kinder to these rules: it shows the best of them on the same {n_orgs} organizations they were picked "
        f"on.</p><p>{BAR_WORDS}</p>", paired_bars("Rule", RIGHT, FOUND, rows, names=True)])


# ---------------------------------------------------------------------------
# Choice 2: which scores the checker reads
# ---------------------------------------------------------------------------

def band_section(tuning: dict, status: str, choice: dict, settings: MappingSettings) -> list[str]:
    """What each floor finds and costs."""
    checked, bands, low = settings.checked_level, at_top(tuning, settings), tuning[SAMPLE_TABLE].iloc[0]["low"]
    now, lowest = bands.loc[low], bands.iloc[-1]
    heading = f"2. Which {checked} scores it reads"
    if lowest["floor"] < low and lowest["recall"] - now["recall"] < LITTLE:
        heading += f": below {low:g} costs more and finds little"
    rows = []
    for floor, r in bands.iterrows():
        chosen = floor == low
        cost = [(100 * r["usd"] / bands["usd"].max(), f"${r['usd']:,.0f}", "")]
        rows.append((f"{floor:g}<small>{status.lower()}</small>" if chosen else f"{floor:g}", chosen, share(r["recall"]), cost))
    return [f"<h2>{heading}</h2>",
            f"<p>This section is only about {checked}s, the one level the checker reads. The share of {checked} matches that "
            f"are right goes from {bands.iloc[0]['precision']:.0f}% when it reads from {bands.iloc[0]['floor']:g}, to "
            f"{now['precision']:.0f}% from {low:g} and {lowest['precision']:.0f}% from {lowest['floor']:g}.</p>",
            paired_bars("Reads from", f"Right {checked} matches found", "Checker cost, all organizations", rows),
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
    top_rows = [(f"{r['top']:g}" if r["top"] <= 1 else "never", r["top"] == high, share(r[precision]), share(r[recall]))
                for _, r in bands[bands["floor"] == low].iterrows()]
    return more("Choice 2: how the range was chosen", [
        "<p>The top is the one that finds the most, among those whose share of right matches is not clearly below the best. "
        f"The bottom is the highest one that finds {100 * SHARE_FOUND:.0f}% of the extra right matches: those found when reading "
        f"from {lowest:g} and missed when reading from {highest:g}. On all {sample['n_orgs']} organizations this gives "
        f"{rule_pick['floor']:g} to {rule_pick['top']:g}." + (f" The range in use is {low:g} to {high:g}." if differs else "") + "</p>",
        f"<p>We also chose the range on {len(picks)} random halves of the organizations and measured each on the other half. "
        f"{(picks['floor'] == low).sum()} of the {len(picks)} picked {low:g} as the bottom. On average {picks[precision].mean():.1f}% "
        f"of matches were right and {picks[recall].mean():.1f}% were found. Against Jev alone this "
        f"{'meets' if rule_pick['meets_bar'] else 'does not meet'} our bar.</p>",
        "<h3>What each step down adds</h3>",
        key([("Right matches", RIGHT_COLOR, ""), ("Wrong matches", FIX_COLOR, "")]),
        paired_bars("Step", "Matches each step adds", "Share of the extra right matches found so far, and what each new one cost",
                    step_rows),
        f"<p>The last two steps rest on only {steps['extra_right'].iloc[-2]} and {steps['extra_right'].iloc[-1]} right matches, so "
        "their costs are rough.</p>",
        f"<h3>Where it stops reading and accepts, reading from {low:g}</h3>", paired_bars("Accepts from", RIGHT, FOUND, top_rows)])


# ---------------------------------------------------------------------------
# Choice 3: a check on another level
# ---------------------------------------------------------------------------

def could_change(levels: pd.DataFrame, settings: MappingSettings) -> str:
    """What a check could change at each level that has none, in words."""
    sentences = []
    for r in levels[levels["level"] != settings.checked_level].iloc[::-1].itertuples():
        recall, precision = (100 * CHECK_GETS * n / of for n, of in ((r.missed_in_band, r.right), (r.wrong_in_band, r.matched)))
        sentences.append(f"<b>{r.level}s:</b> a check could change {r.missed_in_band} missed matches and {r.wrong_in_band} wrong ones. "
                         f"A third is {points(recall)} of recall and {precision:.0f} of precision.")
    return "<p>A real check gets about a third of what a perfect one could. " + " ".join(sentences) + "</p>"


def result_words(rates: pd.DataFrame, facts: pd.Series) -> str:
    """One trial or test of a check, in words."""
    level, moves = facts["level"], {}
    for measure in ("precision", "recall"):
        row = pick(rates, version=WITH_CHECK, level=level, measure=measure)
        moves[measure] = f"{measure} {row['change']:+.1f} points (95% range {row['change_lo']:+.1f} to {row['change_hi']:+.1f})"
    cheaper = "and also meets it" if facts["free_meets_bar"] else "but does not meet it"
    return (f"On {facts['n_orgs']} organizations (${facts['usd']:,.2f}), wrong {level} matches go from {facts['wrong_now']} to "
            f"{facts['wrong_with']}: {moves['precision']}, {moves['recall']}. This "
            f"{'meets' if facts['check_meets_bar'] else 'does not meet'} our bar. Raising Jev's cutoff instead is free, {cheaper}.")


def levels_section(tuning: dict, choice: dict, settings: MappingSettings) -> list[str]:
    """Why a check on another level was looked at, each trial and test, and the decision."""
    results = choice.get("results", [])
    names = [f"{tuning[r['table'] + '_facts'].iloc[0]['level']}s" for r in results[:1]]
    heading = f"3. Check {names[0] if names else 'another level'} too"
    if choice.get("in_short"):
        heading += f": {choice['in_short']}"
    html = [f"<h2>{heading}</h2>", f"<h3>{'Why we looked' if results else 'What a check could still change'}</h3>",
            could_change(tuning["levels"], settings), room_chart(tuning["levels"])]
    if results:
        html.append(f"<p>{BAR_WORDS}</p>")
        # one scale for every trial and test, starting at the 10 below the lowest range
        level = tuning[f"{results[0]['table']}_facts"].iloc[0]["level"]
        rates = pd.concat([tuning[f"{result['table']}_rates"] for result in results])
        lowest = rates.loc[rates["level"] == level, "lo"].min()
        start = min(10 * (lowest // 10), 90)
        html.append("<p class='key'>Dots: the result. Bars: its 95% range. \"Higher\" and \"lower\" compare with the first row, on "
                    f"the same organizations, so two bars can overlap and still differ. The scale starts at {start:.0f}%.</p>")
    for result in results:
        rates, facts = tuning[f"{result['table']}_rates"], tuning[f"{result['table']}_facts"].iloc[0]

        def side(version, measure):
            """One dot: its value, its range, and whether it moved against the method without the check."""
            row = pick(rates, version=version, level=facts["level"], measure=measure)
            return row["value"], row["lo"], row["hi"], "" if version == METHOD else verdict(row)
        rows = [(name, version == WITH_CHECK, side(version, "precision"), side(version, "recall"))
                for version, name in ((METHOD, f"No {facts['level']} check: Jev's scores, plus parents of matched {settings.checked_level}s"),
                                      (FREE_CUTOFF, f"Free: only accept Jev scores of {facts['free_cutoff']:g} or more"),
                                      (WITH_CHECK, f"With their own check, {facts['low']:g} to {facts['high']:g}"))]
        html += [f"<h3>{result['heading']}</h3>", f"<p>{result_words(rates, facts)} {result.get('note', '')}</p>",
                 range_rows(f"{facts['level']}s", f"{RIGHT} (precision)", f"{FOUND} (recall)", rows, start)]
    return html + where_it_stands(choice)


def levels_detail(tuning: dict, choice: dict) -> str:
    """The rule for trying a check on a level, and the counts of each trial."""
    html = ["<p><b>Suggested rule:</b> try a check on a level when a third of what it could fix, in precision or recall, is "
            f"{BAR_GAIN} points or more. Adopt it only if a trial meets our bar and beats a free change of cutoff, and a test on "
            "other organizations also meets the bar.</p>"]
    for result in choice.get("results", []):
        facts = tuning[f"{result['table']}_facts"].iloc[0]
        cost = f" On all organizations it would cost about ${facts['full_run_usd']:,.0f}." if "full_run_usd" in facts else ""
        html.append(f"<p><b>{result['heading']}:</b> {facts['calls']:,} calls, ${facts['usd']:,.2f}. The check removed "
                    f"{facts['removed']} {facts['level']} matches, {facts['removed_right']} of them right, and added {facts['added']}, "
                    f"{facts['added_right']} of them right.{cost}</p>")
    return more("Choice 3: the rule, and what was tried", html + [f"<p>{note}</p>" for note in choice.get("detail", [])])


# ---------------------------------------------------------------------------
# Choices 4 and 5: which lines of work count
# ---------------------------------------------------------------------------

def lines_section(tuning: dict, core: dict, minor: dict, settings: MappingSettings) -> list[str]:
    """Core lines first, and leaving minor lines out."""
    lines, checked = tuning["lines"].set_index("version"), settings.checked_level
    dropped = [f"{name} drops {lines.loc[version, 'dropped']} {checked} matches, {lines.loc[version, 'dropped_right']} of them right."
               for version, name in ((CORE_FIRST, "Core lines first"), (NO_MINOR, "Leaving out minor lines"))]
    still_open = {core["status"], minor["status"]} == {OPEN}
    stands = where_it_stands(core) if core == minor else [
        "<h3>Where it stands</h3>",
        *[f"<p><b>Choice {number}, {name}: {choice['status'].lower()}</b>"
          f"{' (' + choice['decided'] + ')' if choice.get('decided') else ''}. {choice.get('note', '')}</p>"
          for number, name, choice in ((4, "core lines", core), (5, "minor lines", minor))]]
    return [f"<h2>4 and 5. Core and minor lines{': these need new labels' if still_open else ''}</h2>",
            f"<p>{' '.join(dropped)} But today a match counts as right if any one text supports it, even a side activity, so these "
            "numbers can't show which matches are a main part of an organization's work.</p>", *stands]


def lines_detail(tuning: dict, settings: MappingSettings) -> str:
    """Accuracy at each level, and coverage of all organizations, for choices 4 and 5."""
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
    return more("Choices 4 and 5 in full", html)


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------

def check_choices(tuning: dict, choices: dict, settings: MappingSettings) -> None:
    """Stop if a choice is missing or has an unknown status, or if the saved numbers are about another band."""
    missing = [name for name in STANDARD_CHOICES if name not in choices]
    if missing:
        raise ValueError(f"The project's choices leave out {missing}")
    unknown = {name: choice["status"] for name, choice in choices.items() if choice["status"] not in STATUSES}
    if unknown:
        raise ValueError(f"A choice's status can be {STATUSES}, not {unknown}")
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
        choices: The project's decisions: one dict for each of STANDARD_CHOICES, then any choices of its own. Each has
            status (one of STATUSES), and optionally decided (who and when), short (a few words for the table) and note.
            "levels" can also have in_short (the end of its heading), detail (paragraphs for the folded part) and results: one
            dict per trial or test, oldest first, with table (the name it was measured under), heading and note.
            A choice of the project's own also has question, without, with and text (its section, in HTML).

    Returns:
        The page's path.
    """
    tuning = read_tuning(folder)
    check_choices(tuning, choices, settings)
    sample = tuning[SAMPLE_TABLE].iloc[0]
    status = ADOPTED if choices["band"]["status"] == ADOPTED else "Suggested"
    own = [(number, choice) for number, (name, choice) in enumerate(choices.items(), start=1) if name not in STANDARD_CHOICES]

    html = [
        back_link(page.get("progress_url")),
        f"<h1>{settings.project} Tuning Report: optimizing LLM calls</h1>",
        f"<p class='sub'>Tested on {sample['n_orgs']} organizations ({sample['n_texts']:,} texts) that an AI model, the labeller, "
        f"also matched. We treat its answers as right. {page.get('tuning_note', '')}</p>",
        headline_tiles(tuning, settings),
        *method_section(tuning, status, settings),
        *choices_table(tuning, choices, settings),
        *checker_section(tuning, status, choices["checker"], settings),
        *band_section(tuning, status, choices["band"], settings),
        *levels_section(tuning, choices["levels"], settings),
        *lines_section(tuning, choices["core lines"], choices["minor lines"], settings),
        f"<h2>6. Where we ask about {settings.deepest_level_plural}</h2>", *where_it_stands(choices["deepest"])[1:],
        *[part for number, choice in own
          for part in (f"<h2>{number}. {choice['question']}</h2>", choice["text"], *where_it_stands(choice))],
        "<h2>More detail</h2>",
        more("Words used here", [terms(sample)]),
        rules_detail(tuning, status, settings),
        band_detail(tuning, settings),
        levels_detail(tuning, choices["levels"]),
        lines_detail(tuning, settings),
        "<p class='sub'>The mistakes that remain, and their causes, are in Reports 3 and 4.</p>",
        written_by("tuning_report.py")]
    search = (f"Tuning report for the {settings.taxonomy_name} mapping: the method, every choice that led to it, and what each "
              "one gains or costs.")
    return write_page(html, f"{settings.project} Tuning Report", search, out_folder, PAGE_FILE,
                      style=HEADLINE_STYLE + TUNING_STYLE)
