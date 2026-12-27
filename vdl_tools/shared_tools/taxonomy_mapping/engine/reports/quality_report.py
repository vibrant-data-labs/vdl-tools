"""
Report 3: mapping quality
=========================

The top of the page has four large numbers, accuracy, coverage and the main reasons for mistakes
(quality_headline.py), and how often each kind of text matches (text_sources.py). Everything else opens on
click: the words, accuracy by top-level entry and kind of text, depth and taxonomy reached, how mistakes are
read, what each step cost, and what the test can't tell.

What the numbers are compared with depends on the run:

- a first mapping: an earlier mapping of the same organizations, if the project gives one. A folded section says
  what the AI checker adds to Jev's scores alone.
- an update run: the previous run (its coverage and what changed). An update run labels nothing, so its accuracy
  is the last test's, computed from the run it was measured on.

Reads a finished run and its labels. Every sentence is built from the run's own numbers. No paid calls. Moved
from oneearth/jev/solutions/quality_report.py.
"""

from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import (
    checker_yes,
    plain_cutoff_rule,
    score_matrix,
    three_zone_rule,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.comparison import (
    NEW,
    OLD,
    compare_with_earlier,
    compare_with_previous,
    entries_reached,
    load_run,
    share_reaching,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.error_groups import (
    ANSWER_NAMES,
    find_mistakes,
    mistake_groups,
    mistakes_section,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import (
    BY_COUNT,
    MIN_YES,
    N_RESAMPLES,
    add_organizations,
    axis_start,
    change_text,
    deepest_level,
    depth_outcome,
    depth_outcomes,
    load_test_sample,
    org_counts,
    pick,
    rates,
    rates_by_level,
    shares,
    stop_words,
    test_outcomes,
    to_orgs,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    HEADLINE_STYLE,
    NOTICE_STYLE,
    back_link,
    bullets,
    html_table,
    model_name,
    more,
    svg,
    tiles,
    write_page,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_charts import (
    DEPTH_COLORS,
    REACH_BINS,
    change_chart,
    group_scatter,
    kind_chart,
    outcome_chart,
    reach_chart,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import (
    accuracy_charts,
    accuracy_words,
    coverage_charts,
    day,
    mistakes_overview,
    percent,
    verdict,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.text_sources import match_rate_section
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

PAGE_FILE = "report3_mapping_quality.html"
NO_CHART = f"<p>No group has {MIN_YES} correct matches in the test sample, too few to chart.</p>"

# the two versions of the mapping compared in "What the AI checker adds"
JEV, FULL = "Jev's scores alone", "With the checker"

# how often the checker says yes, by Jev's score: its band is cut at these points
BAND_CUTS = (0.4, 0.6)

# the extraction's labels for a line of work, in the page's words
KINDS = {"specificity": ("How specific the line of work is",
                         {"specific": "specific", "area_only": "names an area only", "no_subject": "no subject"}),
         "prominence": ("How central it is to the organization",
                        {"core": "core work", "secondary": "secondary work", "minor": "minor work"})}


def upper_words(settings: MappingSettings) -> str:
    """The levels above the checked one, e.g. "Pillars and Sub-Pillars"."""
    return " and ".join(f"{level}s" for level in settings.levels[:-1])


# ---------------------------------------------------------------------------
# Accuracy by group (test sample)
# ---------------------------------------------------------------------------

def rates_by_top_entry(test: dict, settings: MappingSettings) -> pd.DataFrame:
    """Checked-level precision and recall within each top-level entry ("group")."""
    nodes, tables = test["nodes"], []
    for name in nodes.loc[nodes["level"] == settings.top_level, "name"]:
        columns = np.where((nodes["level"] == settings.checked_level) & (nodes[settings.top_level] == name))[0]
        counts = {FULL: org_counts(test["matched"], test["labelled"], columns)}
        tables.append(rates(counts, test["draws"]).assign(group=name))
    return pd.concat(tables, ignore_index=True)


def top_entry_section(by_top: pd.DataFrame, settings: MappingSettings) -> list[str]:
    """Precision against recall for each top-level entry."""
    top, checked = settings.top_level, settings.checked_level
    precision = by_top[by_top["measure"] == "precision"].set_index("group")
    recall = by_top[by_top["measure"] == "recall"].set_index("group")
    table = pd.DataFrame({"n_right": precision["n_right"], "precision": precision["value"], "p_lo": precision["lo"],
                          "p_hi": precision["hi"], "recall": recall["value"], "r_lo": recall["lo"],
                          "r_hi": recall["hi"]}).reset_index()
    table["thin"] = table["n_right"] < MIN_YES
    table["tip"] = [
        f"{r.group}: precision {r.precision:.1f}%, recall {r.recall:.1f}%; only {r.n_right} correct matches in the "
        "sample, too few for a range" if r.thin else
        f"{r.group}: precision {r.precision:.1f}% (range {r.p_lo:.1f} to {r.p_hi:.1f}), recall {r.recall:.1f}% (range "
        f"{r.r_lo:.1f} to {r.r_hi:.1f}); {r.n_right} correct matches in the sample" for r in table.itertuples()]
    start = axis_start(by_top, step=5)
    not_shown = table.loc[table["precision"].isna(), "group"].tolist()
    return [
        f"<h3>{checked} accuracy by {top} (test sample)</h3>",
        f"<p>{checked} precision against recall, counting only the {checked}s under each {top}. Better is up and to "
        f"the right; both axes start at {start:.0f}%. The bigger the dot, the more correct {checked} matches "
        f"the sample has there ('correct matches' in the legend); the bars are 95% ranges. Open dots: fewer than "
        f"{MIN_YES} correct matches, too few to read. Hover over a dot for its numbers; click a {top} in the legend to "
        "pick it out.</p>",
        svg(group_scatter(table, start, top)),
        f"<p>Not shown: {', '.join(not_shown)} (no {checked} matches in the sample).</p>" if not_shown else ""]


def text_kind_section(test: dict, run: dict, settings: MappingSettings) -> list[str]:
    """Checked-level precision and recall per text, by the extraction's labels for the line of work."""
    checked = settings.checked_level
    columns = test["columns"][checked]
    per_text = org_counts(test["matched_texts"], test["labelled_texts"], columns)
    org_of_text = pd.factorize(test["units"]["uid"])[0]
    texts = read_table(run["folder"], run["record"]["files"]["units"], [UNIT_ID, *KINDS]).set_index(UNIT_ID)

    def counts_per_org(in_group):
        """Counts per organization on these texts, so the ranges resample organizations."""
        counts = np.zeros((len(test["orgs"]), 3))
        np.add.at(counts, org_of_text[in_group], per_text[in_group])
        return counts

    # each grouping's kinds, best first; an organization's description is no extracted line, so it stands alone
    groupings, n_texts = {}, {}
    for column, (grouping, names) in KINDS.items():
        kind = test["units"][UNIT_ID].map(texts[column]).map(names)
        groupings[grouping] = {name: counts_per_org(kind == name) for name in names.values() if (kind == name).any()}
        n_texts |= kind.value_counts().to_dict()
    is_description = test["units"][UNIT_ID].map(texts["specificity"]).isna()
    n_texts["organization description"] = int(is_description.sum())
    first = next(iter(groupings))
    groupings = {first: groupings.pop(first),
                 "Organization descriptions": {"organization description": counts_per_org(is_description)}, **groupings}

    table = pd.concat([rates(counts, test["draws"]).assign(grouping=grouping) for grouping, counts in groupings.items()],
                      ignore_index=True).rename(columns={"version": "kind"})
    enough = table[table["n_right"] >= MIN_YES]
    chart_data = enough.assign(label=enough["kind"] + " (" + enough["n_right"].astype(str) + ")")

    # differences from the first kind of each grouping that are clear of chance
    clear = enough[(enough["change_lo"] > 0) | (enough["change_hi"] < 0)]
    differences = [f"{r.measure} on {r.kind} lines is {'higher' if r.change_lo > 0 else 'lower'} than on "
                   f"{next(iter(groupings[r.grouping]))} lines ({r.change_lo:+.1f} to {r.change_hi:+.1f} points)"
                   for r in clear.itertuples()]
    note = ("Differences clear of chance: " + "; ".join(differences) + "." if differences else
            "No group differs from the first of its grouping by more than chance.")

    rows = []
    for (grouping, kind), pair in table.groupby(["grouping", "kind"], sort=False):
        n_right = int(pair["n_right"].iloc[0])
        thin = n_right < MIN_YES
        numbers = {r.measure: "" if thin else f"{r.value:.1f} ({r.lo:.1f} to {r.hi:.1f})" for r in pair.itertuples()}
        rows.append({"grouping": grouping, "texts": f"{n_texts[kind]:,}", "kind": kind,
                     f"{checked}s the labeller says fit": n_right,
                     f"{checked} precision (95% range)": numbers["precision"],
                     f"{checked} recall (95% range)": numbers["recall"], "note": "too few to read" if thin else ""})
    return [
        f"<h3>{checked} accuracy by kind of text (test sample)</h3>",
        "<p>The extraction labels each line of work it writes: how specific it is (says what the work is, names "
        "only an area, or has no subject) and how central it is to the organization (core, secondary or minor). "
        f"Here precision and recall are counted per text: a (text, {checked}) pair is right when the labeller said "
        "yes to it for that text, so the numbers differ from the per-organization ones above. Organizations' "
        f"descriptions are not extracted lines, so they have a row of their own. Fewer than {MIN_YES} {checked}s the "
        "labeller says fit: too few to read, and left out of the chart. In brackets: the "
        f"{checked}s the labeller says fit those texts. Hover over a dot for its numbers.</p>",
        svg(kind_chart(chart_data, axis_start(enough))) if len(enough) else NO_CHART, f"<p>{note}</p>",
        "<details><summary>The numbers, with the groups too small to read</summary>" + html_table(pd.DataFrame(rows))
        + "</details>"]


# ---------------------------------------------------------------------------
# Depth and reach (all organizations, no labels)
# ---------------------------------------------------------------------------

def depth_section(run: dict, settings: MappingSettings) -> list[str]:
    """How many organizations have a match and how deep it goes, overall and by top-level entry."""
    top, middle, checked = settings.levels
    *outcomes, nothing = depth_outcomes(settings)
    nodes, orgs, funding = run["nodes"], run["orgs"], run["funding"]
    has_match = run["matched"].any(1)
    outcome = deepest_level(run["matched"], run, settings)
    overall = shares(outcome[has_match], outcomes, funding[has_match])

    # inside a top-level entry: its own part of the taxonomy, and the funding the export's split puts there
    paths = run["funding_paths"].assign(usd=lambda t: t["FundingFrac"] * t["id"].map(dict(zip(orgs["uid"], funding))))
    usd = paths.groupby(["level0", "id"])["usd"].sum()
    groups = {}
    for name in nodes.loc[nodes["level"] == top, "name"]:
        inside = deepest_level(run["matched"] & (nodes[top] == name).to_numpy(), run, settings)
        there = inside != nothing
        if there.any():
            groups[name] = (inside[there], usd[name].reindex(orgs.loc[there, "uid"]).fillna(0))
    groups = dict(sorted(groups.items(), key=lambda item: -len(item[1][0])))
    bars = [overall.assign(group=f"All organizations with a match ({has_match.sum():,})")]
    bars += [shares(inside, outcomes, dollars).assign(group=f"{name} ({len(inside):,})")
             for name, (inside, dollars) in groups.items()]
    return [
        "<h3>How deep the mapping goes (all organizations)</h3>",
        f"<p>The {has_match.sum():,} organizations with a match, by the deepest level they reach ('stops at a "
        f"{middle}': matched to a {middle} but no {checked} under it): overall, then within each {top} (an "
        f"organization under two {top}s counts in both; its funding within a {top} is the share the export's funding "
        "split puts there). The number after each name is how many organizations it has. Hover over a bar for its "
        "numbers.</p>",
        svg(outcome_chart(pd.concat(bars), DEPTH_COLORS, width=260, row_height=22))]


def reach_section(run: dict, settings: MappingSettings) -> list[str]:
    """How many of the taxonomy's entries have organizations, at each level."""
    checked, deepest = settings.checked_level, settings.deepest_level
    nodes, levels = run["nodes"], [*settings.levels, settings.deepest_level]
    plural = {**{level: f"{level}s" for level in settings.levels}, deepest: settings.deepest_level_plural}
    entries = pd.DataFrame({"level": nodes["level"], "name": nodes["name"], "orgs": run["matched"].sum(0)})

    # the deepest level isn't in the matrix: count its organizations from the export's paths
    top, middle, _ = settings.levels
    paths = run["paths"].dropna(subset=[deepest])
    paths = paths.assign(**{middle: [name.removeprefix(f"{t}: ") for name, t in zip(paths[middle], paths[top])]})
    n_orgs = paths.groupby(levels)["id"].nunique().rename("orgs").reset_index()
    deep = run["deepest_entries"][levels].merge(n_orgs, on=levels, how="left").fillna({"orgs": 0})
    entries = pd.concat([entries, deep.assign(level=deepest, name=deep[deepest])[["level", "name", "orgs"]]], ignore_index=True)
    entries["orgs"] = entries["orgs"].astype(int)
    bins = list(REACH_BINS)
    entries["bin"] = pd.cut(entries["orgs"], [-1, 0, 9, 99, np.inf], labels=bins).astype(str)

    rows = []
    for level, group in entries.groupby("level", sort=False):
        for rank, name in enumerate(bins):
            names = group[group["bin"] == name].sort_values("orgs")["name"].tolist()
            tip = f"{plural[level]}: {len(names)} with {name}"
            if rank < 2 and names:                                  # few enough to be worth naming
                tip += ": " + "; ".join(names[:12]) + ("; …" if len(names) > 12 else "")
            rows.append({"level label": f"{plural[level]} ({len(group):,})", "bin": name, "rank": rank,
                         "entries": len(names), "tip": tip})
    thin = entries[(entries["level"] == checked) & (entries["orgs"] < 10)]
    thin = (thin.groupby("orgs")["name"].agg(lambda names: ", ".join(sorted(names))).reset_index()
            .rename(columns={"orgs": "organizations", "name": f"{checked}s"}))

    def reached(level, at_least):
        orgs = entries.loc[entries["level"] == level, "orgs"]
        return f"{(orgs >= at_least).sum():,} of {len(orgs):,}"
    sentence = (f"{reached(checked, 1)} {checked}s have at least one "
                f"organization, and {reached(checked, 10)} have 10 or more. For {plural[deepest]}: "
                f"{reached(deepest, 1)} and {reached(deepest, 10)}.")
    return [
        "<h3>How much of the taxonomy is reached (all organizations)</h3>",
        f"<p>{sentence} The chart shows each level's entries by how many organizations the mapping puts there. Hover over a bar to see the "
        "entries with few or no organizations.</p>",
        svg(reach_chart(pd.DataFrame(rows))),
        *([f"<p>{checked}s with fewer than 10 organizations:</p>", html_table(thin)] if len(thin) else [])]


# ---------------------------------------------------------------------------
# What this test can't tell
# ---------------------------------------------------------------------------

def untested_groups(run: dict, test: dict) -> str:
    """The groups of organizations, by where their texts come from, that the test sample has none of."""
    orgs = run["orgs"].assign(fund=run["funding"])
    in_test = set(orgs.loc[orgs["uid"].isin(test["orgs"]), "text_status"])
    groups = orgs[~orgs["text_status"].isin(in_test)].groupby("text_status").agg(n=("uid", "size"), usd=("fund", "sum"))
    return "; ".join(f"{r.Index} ({r.n:,} organization{'s' if r.n != 1 else ''}, {100 * r.usd / orgs['fund'].sum():.1f}% of funding)"
                     for r in groups.sort_values("n", ascending=False).itertuples())


def yes_rates(samples: dict[str, pd.DataFrame], settings: MappingSettings) -> pd.DataFrame:
    """How often the checker says yes, by Jev's score, on each sample it read (answered pairs)."""
    low, high = settings.check_band
    cuts = [low, *BAND_CUTS, high]
    rows = []
    for name, checks in samples.items():
        read = checks[checks["answered"] & (checks["prob"] >= low) & (checks["prob"] < high)]
        row = {"the checker read": name, f"borderline {settings.checked_level}s answered": f"{len(read):,}"}
        for start, end in zip(cuts[:-1], cuts[1:]):
            part = read[(read["prob"] >= start) & (read["prob"] < end)]
            row[f"% yes, Jev {start:g} to {end:g}"] = f"{100 * (part['answer'] == 'yes').mean():.1f}%"
        rows.append(row)
    return pd.DataFrame(rows)


def limits_section(test: dict, run: dict, checks: pd.DataFrame, untested: str, settings: MappingSettings) -> list[str]:
    """What could make the test sample's numbers look better or worse than the mapping is."""
    checked = settings.checked_level
    samples = {"the test sample": test["checks"], "all organizations": checks}
    working = run["record"]["label_runs"].get("working")
    if working:                                             # the sample the checker's instructions were tuned on
        samples = {"the working sample": pd.read_parquet(working["checks"]), **samples}
    table = yes_rates(samples, settings)
    top_rates = table.set_index("the checker read")[table.columns[-1]]

    # yes answers on entries Jev scored below the labeller's list for every text
    list_floor = test["record"]["list_floor"]
    best_score = np.maximum.reduceat(test["S"], test["starts"], axis=0)
    yes = test["labelled"][:, test["columns"][checked]]
    n_below_list = int((yes & (best_score[:, test["columns"][checked]] < list_floor)).sum())

    limits = [
        f"<b>Is this sample like the others?</b> How often the checker says yes to a {checked} Jev scored "
        f"{BAND_CUTS[-1]:g} to {settings.check_band[1]:g} (answered pairs only): "
        + "; ".join(f"{name}, {rate}" for name, rate in top_rates.items())
        + ". A sample where it accepts more than across all organizations would flatter the mapping."]
    if untested:
        limits.append(f"<b>Not tested.</b> Organizations whose texts come from groups the test sample has none of: {untested}.")
    limits += [
        f"<b>Off Jev's list.</b> The labeller was shown the entries Jev scored {list_floor:g} or more and could add "
        f"others; this sample had no from-scratch check (check share {test['record']['check_share']}). "
        f"{n_below_list} of its {int(yes.sum()):,} {checked} yes answers are on entries Jev scored below "
        f"{list_floor:g} for every text of the organization; any it did not add can't be counted as missed, so "
        "recall here is recall among what the labeller found."]
    n_unanswered = int((~checks["answered"]).sum())
    if n_unanswered:
        limits.append(f"<b>Pairs left unanswered.</b> {n_unanswered:,} borderline pairs have no answer although their "
                      "call was answered (the checker left them out, or returned nothing); they count as not matched.")
    return [bullets(limits),
            "<details><summary>How often the checker says yes, by Jev's score, on each sample</summary>"
            + html_table(table) + "</details>"]


def unfinished_notice(record: dict, checks: pd.DataFrame, units: pd.DataFrame, test: dict, settings: MappingSettings) -> str:
    """The box at the top while some of the checker's calls have no answer; nothing once all have."""
    answers = record["steps"]["checker"]["answers_from"]
    if not answers["not answered"]:
        return ""

    def gaps(asked, texts):
        """Borderline pairs without an answer, of how many, and the organizations they touch."""
        missing = asked[~asked["answered"]]
        return len(missing), len(asked), texts.loc[texts[UNIT_ID].isin(missing[UNIT_ID]), "uid"].nunique()
    n_missing, n_pairs, n_orgs = gaps(checks, units)
    test_missing, test_pairs, test_orgs = gaps(test["checks"], test["units"])
    return (f"<div class='notice'><b>Not final: the checker's full run is unfinished.</b> {answers['not answered']:,} of its "
            f"{sum(answers.values()):,} calls have no answer yet ({n_missing:,} of {n_pairs:,} borderline (text, "
            f"{settings.checked_level}) pairs, at {n_orgs:,} organizations). On the test sample, {test_missing:,} of "
            f"{test_pairs:,} borderline pairs have no answer, at {test_orgs} of {len(test['orgs'])} organizations. A "
            "pair with no answer counts as not matched, so recall, and what the checker adds, are lower bounds until "
            "those calls are made; precision can move either way.</div>")


# ---------------------------------------------------------------------------
# What the AI checker adds
# ---------------------------------------------------------------------------

def checker_section(test: dict, run: dict, checks: pd.DataFrame, jev_matched: np.ndarray, level_rates: pd.DataFrame,
                    settings: MappingSettings) -> list[str]:
    """The mapping with and without its checker: accuracy, cost, coverage, and where it disagrees with the labeller."""
    checked = settings.checked_level
    step = run["record"]["steps"]["checker"]
    n_calls = sum(step["answers_from"].values())
    calls_text = (f"answered {n_calls - step['answers_from']['not answered']:,} of {n_calls:,} calls, "
                  f"${step['spent_usd']:,.0f} in all")

    # test sample: right and wrong matches gained, and the calls they took
    columns = test["columns"][checked]
    before = org_counts(jev_matched, test["labelled"], columns).sum(0)
    after = org_counts(test["matched"], test["labelled"], columns).sum(0)
    extra_right = int(after[1] - before[1])
    extra_wrong = int((after[0] - after[1]) - (before[0] - before[1]))
    test_calls = test["checks"].loc[test["checks"]["answered"], UNIT_ID].nunique()
    calls_each = test_calls / extra_right if extra_right > 0 else None

    outcomes = test_outcomes(settings)
    depth = pd.concat([shares(depth_outcome(m, test, settings), outcomes, test["funding"]).assign(group=version)
                       for version, m in ((JEV, jev_matched), (FULL, test["matched"]))])

    def share(version, outcome):
        return f"{100 * pick(depth, group=version, weight=BY_COUNT, outcome=outcome)['share']:.1f}%"

    def value(version, measure):
        return f"{pick(level_rates, level=checked, version=version, measure=measure)['value']:.1f}%"

    def change(measure):
        return change_text(pick(level_rates, level=checked, version=FULL, measure=measure))
    summary = [
        f"<b>Right matches:</b> {checked} precision {value(JEV, 'precision')} with Jev's scores alone, "
        f"{value(FULL, 'precision')} with the checker, {change('precision')}.",
        f"<b>Matches found:</b> {checked} recall {value(JEV, 'recall')} → {value(FULL, 'recall')}, {change('recall')}.",
        f"<b>Specific matches:</b> test organizations reaching a correct {checked} "
        f"{share(JEV, outcomes[0])} → {share(FULL, outcomes[0])}; stopping at "
        f"{stop_words(settings)} although a {checked} fits {share(JEV, outcomes[2])} → {share(FULL, outcomes[2])}.",
        f"<b>What it costs:</b> on the full mapping the checker has {calls_text} (from the stored token counts). On "
        f"the test sample it answered {test_calls:,} texts, gained {extra_right} correct {checked} matches and "
        + (f"{extra_wrong} wrong ones" if extra_wrong >= 0 else f"removed {-extra_wrong} wrong ones")
        + (f": about {calls_each:.1f} calls for each extra correct match." if calls_each else "."),
        checker_on_all_organizations(run, checks, settings)]

    return [
        bullets(summary),
        f"<p>Each dot is the change in percentage points from {JEV} to the mapping with the checker, measured "
        f"on the same organizations; the bar is its 95% range. {upper_words(settings)} move only because an accepted "
        f"{checked} brings its parents, or a {checked} the plain rule matched is no longer matched.</p>",
        svg(change_chart(level_rates[level_rates["version"] == FULL], "What the checker adds")),
        *disagreements(test, settings)]


def disagreements(test: dict, settings: MappingSettings) -> list[str]:
    """Every borderline pair of the test sample, by the checker's answer against the labeller's."""
    checked = settings.checked_level
    low, high = settings.check_band
    band = test["checks"][(test["checks"]["prob"] >= low) & (test["checks"]["prob"] < high)]
    yes_pairs = test["labels"].loc[test["labels"]["answer"] == "yes", [UNIT_ID, "node_id"]].drop_duplicates()
    band = band.merge(yes_pairs.assign(labeller_yes=True), on=[UNIT_ID, "node_id"], how="left")
    band["labeller_yes"] = band["labeller_yes"].notna()
    no_answer = "no answer (the call failed)"
    band["said"] = band["answer"].map(ANSWER_NAMES).where(band["answered"], no_answer)

    counts = band.groupby("said")["labeller_yes"].agg(["size", "sum"]).reindex([*ANSWER_NAMES.values(), no_answer]).dropna()
    counts = counts.astype(int)
    table = pd.DataFrame({"the checker said": counts.index, f"borderline {checked}s": counts["size"],
                          "the labeller says yes": counts["sum"],
                          "the labeller says no or partly": counts["size"] - counts["sum"]})
    let_in = int((band["answered"] & (band["said"] == "yes") & ~band["labeller_yes"]).sum())
    turned_down = band.loc[band["answered"] & (band["said"] != "yes") & band["labeller_yes"], "said"].value_counts()
    n_waiting = int((~band["answered"] & band["labeller_yes"]).sum())
    return [
        "<h3>Where the checker and the labeller disagree (test sample)</h3>",
        f"<p>Every borderline {checked} on the test sample's texts, by the checker's answer, against the labeller's. "
        f"Of those it answered, it accepted {let_in} the labeller doesn't say yes to, and turned down "
        f"{turned_down.sum()} the labeller says yes to"
        + (f", most often as '{turned_down.index[0]}' ({turned_down.iloc[0]})" if len(turned_down) else "")
        + f". {n_waiting} pairs the labeller says yes to have no checker answer yet. These are where a change "
        "to the checker's instructions would act.</p>",
        html_table(table)]


def checker_on_all_organizations(run: dict, checks: pd.DataFrame, settings: MappingSettings) -> str:
    """How many organizations reach the checked level with and without the checker, and how many it changed."""
    checked = settings.checked_level
    files = run["record"]["files"]
    d = add_organizations(score_matrix(run["nodes"], read_table(run["folder"], files["units"], [UNIT_ID, "uid"]),
                                       read_table(run["folder"], files["scores"]), settings))
    jev = to_orgs(plain_cutoff_rule(d, settings), d)
    full = to_orgs(three_zone_rule(d, checker_yes(d, checks, settings), settings), d)
    orgs = run["orgs"].set_index("uid")
    if (full != run["matched"][orgs.index.get_indexer(d["orgs"])]).any():
        raise ValueError(f"The match rule doesn't give the matches in {run['folder'] / 'export'}: make the export again")

    columns = d["columns"][checked]
    jev, full = jev[:, columns], full[:, columns]
    n_gain, n_lose = (full & ~jev).any(1).sum(), (jev & ~full).any(1).sum()
    return (f"<b>All organizations:</b> {jev.any(1).sum():,} organizations reach a {checked} with Jev's scores alone, "
            f"{full.any(1).sum():,} with the checker; {n_gain:,} gain a {checked} and {n_lose:,} lose one.")


# ---------------------------------------------------------------------------
# What the run cost
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------

def terms_box(n_test: int, labeller: str, checker: str, settings: MappingSettings) -> str:
    """The words the page uses."""
    low, high = settings.check_band
    return (
        "<div class='terms'><b>Words used on this page.</b> "
        "<b>Text:</b> a line of work (one kind of work an organization does, extracted by an AI model from its "
        "website or description) or an organization's short description. "
        "<b>Jev:</b> a fast scoring model that gives, for each text and taxonomy entry, the probability (0 to 1) "
        "that the work fits the entry. "
        f"<b>Checker:</b> {checker}, part of the mapping: it reads the borderline {settings.checked_level}s, Jev "
        f"{low:g} up to {high:g}. <b>Labeller:</b> {labeller}, which read the test sample's texts against the whole "
        "taxonomy without seeing our results; its answers are the reference. "
        f"<b>Test sample:</b> {n_test} organizations, drawn at random within funding deciles and used for nothing "
        "else. <b>Precision:</b> of the matches the mapping makes, the share that are right. "
        "<b>Recall:</b> of the right matches, the share the mapping finds. Both count organizations: an "
        "organization matches an entry if any of its texts does. "
        "<b>95% range:</b> how far a number could move by chance, from re-drawing the test sample "
        f"{N_RESAMPLES:,} times; a change whose range crosses zero <i>could be chance</i>, otherwise we call it "
        "<i>a real change</i>.</div>")


def how_it_works(settings: MappingSettings) -> str:
    """The match rule in one paragraph."""
    top, middle, checked = settings.levels
    low, high = settings.check_band
    main = f"{settings.main_cutoff:g}"
    return (
        f"<p>Jev scores every text against every {top}, {middle} and {checked}. {checked}s Jev scores {high:g} or more "
        f"are accepted; the checker reads the borderline ones (Jev {low:g} up to {high:g}) and accepts or rejects "
        f"each; {checked}s Jev scores below {low:g} are rejected. {upper_words(settings)} come from Jev's scores alone "
        f"(accepted at Jev {main} or more, or {settings.fallback_cutoff:g} if nothing reaches "
        f"{main}; an entry under an accepted one at {settings.child_cutoff:g} or more), plus the parents "
        f"of every accepted {checked}. An organization matches an entry if any of its texts does. "
        f"Below {checked}s sit {settings.deepest_level_plural}.</p>")


def about_run(run: dict, test: dict, settings: MappingSettings) -> str:
    """Which taxonomy, run and labels the page's numbers come from."""
    record = run["record"]
    return (f"<p><b>This run:</b> {record['run']}, {day(record['run_date'])}, on the {settings.taxonomy_name} "
            f"({record['method']['taxonomy_file']}). The labeller read the test sample's {len(test['units']):,} texts with "
            f"instructions {test['record']['prompt_version']}, on {day(test['record']['run_date'])}.</p>")


def headline_tiles(right: pd.Series, found: pd.Series, run: dict, compared: dict | None, settings: MappingSettings) -> str:
    """The four large numbers: right, found, organizations that reach the checked level, and entries in use."""
    checked = settings.checked_level
    reaching, with_10 = share_reaching(run, run["matched"], settings), entries_reached(run, run["matched"], 10, settings)
    n_entries = len(run["columns"][checked])

    def accuracy_below(row, measure):
        """The earlier mapping's number and whether the change is real; without one measured, the range."""
        if not compared or "rates" not in compared:
            return "" if pd.isna(row["value"]) else f"95% range {row['lo']:.0f} to {row['hi']:.0f}"
        before = pick(compared["rates"], level=checked, measure=measure, version=OLD)["value"]
        word = {"higher": "better", "lower": "worse"}.get(verdict(row), "no clear change")
        return f"{compared['label']}: {percent(before)}<br>{word}"

    def count_below(now, before, text):
        """The same for a count of everything, which has no range. Two runs can hold other organizations, so for
        them the page gives no verdict."""
        if not compared:
            return ""
        if "rates" not in compared:
            return f"{compared['label']}: {text}"
        return f"{compared['label']}: {text}<br>" + ("better" if now > before else "worse" if now < before else "no change")
    old_reaching, old_with_10 = (compared["reaching"], compared["entries_with_10"]) if compared else (0, 0)
    return tiles([
        (percent(right["value"]), f"of the {checked}s it assigns are right", accuracy_below(right, "precision")),
        (percent(found["value"]), f"of the right {checked}s are found", accuracy_below(found, "recall")),
        (percent(reaching), f"of all organizations reach a {checked}", count_below(reaching, old_reaching, percent(old_reaching))),
        (str(with_10), f"of {n_entries} {checked}s have 10 or more organizations", count_below(with_10, old_with_10, str(old_with_10)))])


def cautions(compared: dict | None, earlier: dict | None, labeller: str, settings: MappingSettings) -> list[str]:
    """What to know before quoting the page's numbers."""
    notes = []
    if earlier:
        before, now = (percent(compared["description_recall"][version]) for version in (OLD, NEW))
        notes.append(f"{earlier['text_note']} Counting only what the descriptions say, the share of right "
                     f"{settings.checked_level}s found went from {before} to {now}.")
    shared = ""
    if settings.checker_model.split("/")[0] == labeller.split("/")[0]:
        maker = model_name(labeller).split()[0]
        shared = (f"The model that judged the answers and the model that helps make the mapping are both {maker} "
                  "models, so they may share some mistakes. ")
    notes.append(f"{shared}A right match that the judging model overlooked can't be counted as missed.")
    return ["<h2>Before you quote these numbers</h2>", *[f"<p>{note}</p>" for note in notes]]


def build_report(folder: Path, out_folder: Path, settings: MappingSettings, page: dict,
                 earlier: dict | None = None) -> Path:
    """
    Write Report 3 for one run.

    Parameters:
        folder: The run's folder. Its record names the test sample's labels ("label_runs").
        out_folder: Where the page goes.
        settings: The taxonomy's settings.
        page: The project's own words for this run, all optional: "progress_url" and "extraction_note" (who paid for the
            extraction, when the run read no new text).
        earlier: For a first mapping: an earlier one to compare with (see comparison.compare_with_earlier), or None.

    Returns:
        The page's path.
    """
    run = load_run(folder, settings)
    record, checked = run["record"], settings.checked_level
    is_update = bool(record.get("previous_run"))
    if is_update and earlier:
        raise ValueError("An update run is compared with its previous run, so leave out the earlier mapping")
    test = load_test_sample(record["label_runs"]["test"], settings)
    checks = read_table(run["folder"], record["files"]["checks"])
    units = read_table(run["folder"], record["files"]["units"], [UNIT_ID, "uid"])
    labeller = model_name(test["record"]["model"], test["record"]["effort"])
    checker = model_name(settings.checker_model, settings.checker_effort)

    # accuracy with and without the checker, and what this run is compared with
    jev_matched = to_orgs(plain_cutoff_rule(test, settings), test)
    level_rates = rates_by_level({JEV: jev_matched, FULL: test["matched"]}, test)
    new_rates, old_rates, compared = level_rates[level_rates["version"] == FULL], None, None
    if is_update:
        compared = compare_with_previous(run, settings)
    elif earlier:
        compared = compare_with_earlier(test, run, earlier, settings)
        new_rates, old_rates = (compared["rates"][compared["rates"]["version"] == version] for version in (NEW, OLD))
    right, found = (pick(new_rates, level=checked, measure=measure) for measure in ("precision", "recall"))

    # the title, and the lines under it
    title = f"{settings.project} Mapping Quality Report: accuracy and coverage"
    subtitle = (f"{len(run['orgs']):,} organizations mapped. Accuracy was measured on a sample of "
                f"{len(test['orgs'])}, against answers from a separate AI model that did not see the mapping.")
    if is_update:
        subtitle += (" An update run labels nothing, so accuracy is carried forward from the test of "
                     f"{day(test['record']['run_date'])}.")
    if earlier:
        subtitle += f" Each result is compared with {earlier['short']}'s mapping of {day(earlier['date'])}."

    # accuracy
    accuracy_heading, accuracy_text, names = "Accuracy", "", ("", "")
    if earlier:
        accuracy_heading, accuracy_text = accuracy_words(new_rates, old_rates, compared["old_time"], compared["new_time"], settings)
        names = compared["old_name"], compared["new_name"]

    # coverage: "now" only if it wasn't so before
    reaching = share_reaching(run, run["matched"], settings)
    now = " now" if compared and compared["reaching"] <= 50 else ""
    coverage_heading = (f"Coverage: most organizations{now} reach a {checked}" if reaching > 50 else
                        f"Coverage: {percent(reaching)} of organizations reach a {checked}")
    bars = compared["bars"] if compared else [("This mapping", deepest_level(run["matched"], run, settings), run["funding"])]

    # the detail, each part opening on click
    mistakes = find_mistakes(test, settings)
    folds = [
        more("Words used here, and how the mapping works",
             [terms_box(len(test["orgs"]), labeller, checker, settings), how_it_works(settings), about_run(run, test, settings)]),
        more(f"Accuracy by {settings.top_level} and by kind of text",
             [*top_entry_section(rates_by_top_entry(test, settings), settings), *text_kind_section(test, run, settings)]),
        more(f"Depth by {settings.top_level}, and how much of the taxonomy is used",
             [*depth_section(run, settings), *reach_section(run, settings)]),
        more("How we read each mistake", mistakes_section(mistakes, "test sample", labeller, checker, settings))
        if len(mistakes) else ""]
    if is_update and compared["detail"]:
        folds.append(more(f"Which organizations and {checked}s changed", compared["detail"]))
    if not is_update:
        folds.append(more("What the AI checker adds, and its cost",
                          checker_section(test, run, checks, jev_matched, level_rates, settings)))
    if earlier:
        folds.append(more(f"How {earlier['short']}'s mapping differs from this one", [bullets(compared["notes"])]))
    extraction_note = page.get("extraction_note", "reused from an earlier extraction")
    folds.append(more("What each step cost", [cost_table(record, extraction_note, settings)]))
    folds.append(more("What this test can't tell us",
                      limits_section(test, run, checks, untested_groups(run, test), settings)))

    html = [
        back_link(page.get("progress_url")),
        f"<h1>{title}</h1>",
        f"<p class='sub'>{subtitle}</p>",
        unfinished_notice(record, checks, units, test, settings),
        headline_tiles(right, found, run, compared, settings),
        *(["<h2>What changed since the previous run</h2>", bullets(compared["sentences"])] if is_update else []),
        f"<h2>{accuracy_heading}</h2>", f"<p>{accuracy_text}</p>" if accuracy_text else "",
        *accuracy_charts(new_rates, old_rates, *names, settings),
        f"<h2>{coverage_heading}</h2>",
        f"<p>The two runs' bars count only the {compared['n_both']:,} organizations in both.</p>" if is_update else "",
        *coverage_charts(bars, depth_outcomes(settings)),
        *match_rate_section(run["orgs"], run["matched"].any(1), run["matched"][:, run["columns"][checked]].any(1), settings),
        *mistakes_overview(mistakes, mistake_groups(settings), settings),
        *cautions(compared, earlier, test["record"]["model"], settings),
        "<h2>More detail</h2>", *folds,
        "<p class='sub' style='margin-top:28px'>Written by <code>quality_report.py</code> (vdl-tools) from stored "
        "results; no new AI calls.</p>"]
    search = ("Mapping quality report for mapping organizations to a taxonomy: four headline numbers, precision and "
              "recall per level against blind test labels, how deep organizations get, the main reasons for mistakes, "
              "and a comparison with the mapping before it. Detail opens on click.")
    return write_page(html, title, search, out_folder, PAGE_FILE, style=NOTICE_STYLE + HEADLINE_STYLE)
