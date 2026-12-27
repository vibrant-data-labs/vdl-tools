"""
Report 4: what could be improved
================================

From one finished run, for the taxonomy's owner and for our method. The top of the page (improvement_headline.py) shows
where specific work has no checked-level entry, entries that overlap, why work stops short, and entries that Jev, the
fast scoring model, scores too low. The detail opens on click and is built here:

- every topic of stopped work, with examples (``subject_topics.py`` groups the subjects first; without topics,
  subjects count as written),
- where work stops, by middle entry,
- the organizations to find better text for, also written as a list,
- every entry Jev scores too low, definitions that are too narrow, and entries that overlap.

No paid calls. Moved from oneearth/jev/solutions/improvement_report.py.
"""

import json
from html import escape
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.error_groups import ANSWER_COLORS
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.improvement_charts import (
    label_colors,
    overlap_chart,
    stop_chart,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.improvement_headline import (
    FIVE_TILES_STYLE,
    METHOD_OWNER,
    cautions,
    improvement_tiles,
    low_scores_section,
    overlap_overview,
    reasons_section,
    scored_too_low,
    specific_work_section,
    specific_work_table,
    tested_stops,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import load_test_sample
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    NOTICE_STYLE,
    back_link,
    bullets,
    html_table,
    model_name,
    more,
    svg,
    write_page,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import HEADLINE_STYLE
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.stopped_work import (
    ANSWERS_BY_CLOSENESS,
    find_stops,
    load_stopped_work,
    subject_key,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.subject_topics import MIN_TOPIC_ORGS, TOPICS_FOLDER
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

PAGE_FILE = "report4_improvement_suggestions.html"
CANDIDATES_FILE = "better_text_candidates.csv"
# topics
PER_MIDDLE_TOPICS = 5        # the most common topics listed for each middle entry
BROAD_TOPIC = 50             # a topic with more different subjects than this is flagged as loose
N_NAMED_SHOWN = 30           # the checker's own names for a missing entry shown
N_EXAMPLES = 3               # example organizations per topic
# definitions too narrow
MIN_NARROW_TOPIC_ORGS = 5    # a topic needs this many organizations to be listed
MIN_NEAR_MISSES = 10         # an entry needs this many "definition too narrow" answers to be listed
MIN_NARROW_RATIO = 1.0       # suggested when those answers are at least this many per matched text
# overlaps
MIN_SHARED = 20              # two entries need this many shared texts to be listed
TOP_PAIRS = 12               # pairs shown
MIN_NESTED = 0.5             # shown at the top when this share of the smaller one's texts match the other too
# our method
N_LISTED = 12                # organizations shown from the list to find better text for
TOP_JEV_MISSES = 10          # entries in the table of those Jev scored too low

VAGUE_LINE = ["area_only", "no_subject"]        # the extraction's labels for a line that names no specific work
VAGUE_TEXT = ["generic", "too_thin"]            # the checker's words for a text that says too little


# ---------------------------------------------------------------------------
# Where the mapping stops, and why
# ---------------------------------------------------------------------------

def stop_reasons(settings: MappingSettings) -> dict:
    """The reasons a stop can have, by the checker's closest answer; "" is a stop the checker never read."""
    checked = settings.checked_level
    return {"partly_specific": f"a {checked}'s definition too narrow", "partly_general": "text too vague",
            "partly_adjacent": f"related work, not a {checked}'s purpose", "no": f"the checker says no {checked} fits",
            "": f"Jev found no close {checked} (none scored {settings.check_band[0]:g} or more)"}


def label_verdicts(stops: pd.DataFrame, test: dict, settings: MappingSettings) -> pd.Series:
    """What the labeller says about each stop of a test organization: "wrong" (the middle entry itself), "missed" (an
    entry under it fits), or its closest answer on the entries under it ("no" is a real gap)."""
    top, middle, checked = settings.levels
    nodes, labels = test["nodes"], test["labels"]
    row_of = {uid: i for i, uid in enumerate(test["orgs"])}
    labels = labels[(labels["level"] == checked) & (labels["answer"] != "yes")]
    labels = labels.assign(rank=labels["answer"].map(ANSWERS_BY_CLOSENESS.index)).sort_values("rank")
    closest = labels.drop_duplicates(["uid", top, middle]).set_index(["uid", top, middle])["answer"]
    verdicts = []
    for uid, top_name, middle_name in zip(stops["uid"], stops[top], stops[middle]):
        said_yes = test["labelled"][row_of[uid]]
        in_entry = ((nodes[top] == top_name) & (nodes[middle] == middle_name)).to_numpy()
        if said_yes[in_entry & (nodes["level"] == checked).to_numpy()].any():
            verdicts.append("missed")
        elif not said_yes[in_entry & (nodes["level"] == middle).to_numpy()].any():
            verdicts.append("wrong")
        else:
            verdicts.append(closest.get((uid, top_name, middle_name), "no"))
    return pd.Series(verdicts, index=stops.index, dtype=object)


def stops_detail(work: dict, settings: MappingSettings) -> list[str]:
    """How many organizations stop at each middle entry, by the checker's reason."""
    top, middle, checked = settings.levels
    entry = [top, middle]
    reasons = stop_reasons(settings)
    # a stop with an unanswered question may still reach an entry, so it has no reason yet
    answered = work["stops"][~work["stops"]["waiting"]]
    if answered.empty:
        return [f"<p>No work stops at a {middle}.</p>"]

    # organizations per middle entry and reason, for the entries with the most stops
    totals = answered.groupby(entry)["uid"].nunique().sort_values(ascending=False).rename("stops")
    shown = totals.head(settings.middle_entries_shown)
    chart = answered.groupby([*entry, "reason"])["uid"].nunique().rename("n").reset_index().merge(shown, on=entry)
    chart["total"] = chart.merge(work["paths"].groupby(entry)["uid"].nunique().rename("total"), on=entry)["total"]
    chart["label"] = chart[middle] + " (" + chart["stops"].map("{:,}".format) + ")"
    reason_colors = {name: ANSWER_COLORS.get(answer, "#e6e9ed") for answer, name in reasons.items()}
    by_reason = answered.groupby("reason")["uid"].nunique().reindex(list(reasons.values()), fill_value=0)
    return [
        f"<p>Organizations whose work matches the {middle} but none of its {checked}s, by the checker's closest answer: how "
        f"many (left), and as a share of all organizations matched to the {middle} (right). {len(shown)} of the "
        f"{len(totals)} {middle}s with a stop are shown, grouped by {top}: "
        + " · ".join(f"<b style='color:{color}'>{escape(name)}</b>" for name, color in label_colors(chart, settings).items())
        + "</p>",
        svg(stop_chart(chart, reason_colors, settings)),
        "<p>All stops: " + "; ".join(f"{reason} {n:,}" for reason, n in by_reason.items()) + " organizations.</p>"]


def top_only_question(paths: pd.DataFrame, settings: MappingSettings) -> str:
    """The question about work that matches a top-level entry and nothing under it, for the entry with the most."""
    top, middle, _ = settings.levels
    goes_deeper = paths.groupby(["uid", top])[middle].apply(lambda names: names.notna().any())
    top_only = goes_deeper[~goes_deeper].reset_index()[top].value_counts()
    if top_only.empty:
        return ""
    return (f"<p style='margin-top:18px'><b>One more question for {settings.taxonomy_owner}:</b> does work that fits "
            f"{escape(top_only.index[0])} but none of its {middle}s need a {middle} of its own? {top_only.iloc[0]:,} "
            "organizations have such work.</p>")


# ---------------------------------------------------------------------------
# For the taxonomy: topics of specific work without an entry
# ---------------------------------------------------------------------------

def load_topics(folder: Path) -> dict:
    """What subject_topics.py wrote for this run: "topics" (None if not made) and "quote" (or None)."""
    topics_folder = Path(folder) / TOPICS_FOLDER
    quote_file = topics_folder / "quote.json"
    topics_file = topics_folder / "topics.parquet"
    topics = pd.read_parquet(topics_file).dropna(subset=["topic"]) if topics_file.exists() else None
    return {"topics": topics, "quote": json.loads(quote_file.read_text()) if quote_file.exists() else None}


def split_topic_lines(work: dict, topics: pd.DataFrame | None, settings: MappingSettings) -> dict:
    """
    Sort the stopped lines of work by what they point to.

    Returns:
        dict with "missing" (lines that may need a new entry), "widen" (lines an existing entry almost covers), "named"
        (the checker's own names for a missing entry, per text) and the numbers of lines left out.
        ``subject_key`` holds the topic's name for a subject in a topic.
    """
    top, middle, _ = settings.levels
    lines, calls = work["topic_lines"], work["calls"]
    if topics is not None:
        lines = lines.merge(topics[[top, middle, "subject_key", "topic"]], on=[top, middle, "subject_key"], how="left")
        lines["subject_key"] = lines["topic"].fillna(lines["subject_key"])
    named = calls[calls["missing_entry"].str.strip() != ""]
    named = named.assign(name=named["missing_entry"].str.strip().str.lower())[[UNIT_ID, "uid", "name"]]

    # each organization counts once per topic, under its closest answer
    closeness = [*ANSWERS_BY_CLOSENESS, ""]
    lines = lines.assign(rank=lines["answer"].map(closeness.index)).sort_values("rank")
    pair = ["subject_key", middle, "uid"]
    closest = lines.groupby(pair)["rank"].transform("min")
    # "Definition too narrow" points to an entry to widen. If the checker also named a missing entry for that work,
    # the near fit is only the least bad one, so it stays with the likely missing entries.
    is_narrow = lines["answer"] == "partly_specific"
    names_missing = is_narrow & lines[UNIT_ID].isin(named[UNIT_ID])
    names_missing = names_missing.groupby([lines[column] for column in pair]).transform("any")
    to_widen = (closest == 0) & ~names_missing
    missing = lines[~to_widen]
    counts = {"n_orgs": missing["uid"].nunique(), "n_lines": missing[UNIT_ID].nunique()}

    # work that has a place already, elsewhere in the taxonomy
    elsewhere = missing[UNIT_ID].isin(work["reaching_texts"])
    counts["n_elsewhere"] = missing.loc[elsewhere, UNIT_ID].nunique()
    counts["n_orgs_elsewhere_only"] = counts["n_orgs"] - missing.loc[~elsewhere, "uid"].nunique()
    missing = missing.assign(elsewhere=elsewhere)
    if settings.leave_out_placed_elsewhere:
        missing = missing[~elsewhere]
    # work for which the checker named a better entry, one it wasn't asked about
    has_better = missing[UNIT_ID].isin(work["better"][UNIT_ID])
    counts["n_left"], counts["n_better"] = missing[UNIT_ID].nunique(), missing.loc[has_better, UNIT_ID].nunique()
    if settings.leave_out_better_existing:
        missing = missing[~has_better]
    return {"missing": missing, "widen": lines[to_widen & is_narrow], "named": named, **counts}


def example_names(lines: pd.DataFrame, keys: list[str], work: dict) -> pd.Series:
    """For each value of ``keys``: the organizations with the most funding, as one text."""
    lines = lines.drop_duplicates([*keys, "uid"])
    lines = lines.assign(funding=lines["uid"].map(work["funding"])).sort_values("funding", ascending=False)
    return lines.groupby(keys)["uid"].agg(lambda uids: ", ".join(uids.map(work["names"]).drop_duplicates().head(N_EXAMPLES)))


def topics_note(topics: dict, unit: str, middle: str) -> str:
    """How the subjects were counted; a notice while the topics aren't made."""
    if topics["topics"] is not None:
        return (f"Similar subjects within a {middle} are grouped into one named topic (by their text embeddings; "
                "<code>subject_topics.py</code>); a subject close to no other counts on its own. ")
    quote = topics["quote"]
    cost = (f" Its quote ({quote['quote_date']}): at most "
            f"${quote['embed_usd_expected'] + quote['naming_usd_at_most']:.4f}."
            if quote else "")
    return ("</p><div class='notice'><b>The topics aren't made yet.</b> <code>subject_topics.py</code> groups similar "
            f"subjects into named topics, a small paid step.{cost} Until then the {unit}s are counted as written, so "
            "near-synonyms count apart and few reach the minimum.</div><p>")


def count_topics(lines: dict, settings: MappingSettings) -> pd.DataFrame:
    """One row per topic of stopped work and middle entry, the most organizations first: how many organizations it has,
    and for how many of them the checker named a missing entry for that work (named)."""
    key = ["subject_key", settings.levels[1]]
    missing = lines["missing"]
    topics = missing.groupby(key)["uid"].nunique().rename("organizations").reset_index()
    named = missing[missing[UNIT_ID].isin(lines["named"][UNIT_ID])].groupby(key)["uid"].nunique().rename("named")
    topics = topics.merge(named.reset_index(), on=key, how="left").fillna({"named": 0}).astype({"named": int})
    return topics.sort_values("organizations", ascending=False)


def topics_detail(all_topics: pd.DataFrame, lines: dict, topics: dict, work: dict, settings: MappingSettings) -> list[str]:
    """The topics of specific work without a checked-level entry, with examples, and the checker's own names."""
    _, middle, checked = settings.levels
    missing, named = lines["missing"], lines["named"]
    has_topics = topics["topics"] is not None
    unit = "topic" if has_topics else "subject"
    key = ["subject_key", middle]
    topic_names = missing.merge(named[[UNIT_ID, "name"]], on=UNIT_ID).drop_duplicates([*key, "uid", "name"])

    # listed: each middle entry's most common topics, and any topic the checker often named an entry for
    enough = all_topics[all_topics["organizations"] >= MIN_TOPIC_ORGS]
    is_common = enough.groupby(middle).cumcount() < PER_MIDDLE_TOPICS
    listed = enough[is_common | (enough["named"] >= MIN_TOPIC_ORGS)]
    entry_size = missing.groupby(middle)["uid"].nunique()
    listed = (listed.assign(size=listed[middle].map(entry_size))
              .sort_values(["size", "organizations"], ascending=False).drop(columns="size"))

    # the full table, with examples and the subjects behind each topic
    def per_topic(series, default):
        return [series.get(pair, default) for pair in zip(listed["subject_key"], listed[middle])]
    full = listed.rename(columns={"subject_key": unit}).drop(columns="named")
    full["examples (most funding)"] = per_topic(example_names(missing, key, work), "")
    loose = ""
    if has_topics:
        subjects = topics["topics"].rename(columns={"topic": "subject_key", "subject_key": "subject"}).groupby(key)["subject"]
        some = subjects.agg(lambda names: ", ".join(sorted(names)[:8]) + (" ..." if len(names) > 8 else ""))
        full["subjects in it"] = [text or name for text, name in zip(per_topic(some, ""), listed["subject_key"])]
        full["different subjects"] = per_topic(subjects.size(), 1)
        broad = full[full["different subjects"] > BROAD_TOPIC]
        if len(broad):
            loose = (f" Loose groups (more than {BROAD_TOPIC} different subjects): "
                     + "; ".join(f"{name} ({n} subjects)" for name, n in zip(broad[unit], broad["different subjects"]))
                     + ": read their subjects before taking the name at face value.")
    full[f"checker named a missing {checked}"] = listed["named"]
    if not settings.leave_out_placed_elsewhere:
        full[f"same line matched a {checked} elsewhere"] = per_topic(
            missing[missing["elsewhere"]].groupby(key)["uid"].nunique(), 0)
    most_common = topic_names.groupby(key)["name"].agg(
        lambda names: f"{names.value_counts().index[0]} ({names.value_counts().iloc[0]})")
    full["its most common name"] = per_topic(most_common, "")

    # what the counts leave out
    n_elsewhere, n_lines = lines["n_elsewhere"], lines["n_lines"]
    if settings.leave_out_placed_elsewhere:
        left_out = (f"<p>Left out: {n_elsewhere:,} of {n_lines:,} stopped lines of work "
                    f"({100 * n_elsewhere / max(n_lines, 1):.0f}%) that also match a {checked} under another {middle}: the work "
                    f"has a {checked} already, and only this {middle} stops ({lines['n_orgs_elsewhere_only']:,} "
                    "organizations drop out entirely)")
        if settings.leave_out_better_existing:
            left_out += (f"; and {lines['n_better']:,} of the other {lines['n_left']:,} for which the checker named an existing "
                         f"{checked} as a better fit (one Jev scored too low to ask about)")
        left_out += ".</p>"
    else:
        left_out = (f"<p>{n_elsewhere:,} of these {n_lines:,} stopped lines of work "
                    f"({100 * n_elsewhere / max(n_lines, 1):.0f}%) also match a {checked} under another {middle}: the work has "
                    f"a {checked} already, and only this {middle} stops. They are kept in the counts; the full table "
                    f"shows how many each {unit} has.</p>")
    names_shown = named.groupby("name")["uid"].nunique().sort_values(ascending=False).head(N_NAMED_SHOWN)
    names_shown = names_shown.rename_axis("name the checker gave").rename("organizations").reset_index()
    return [
        f"<p>The extraction writes a short subject for each line of work. {topics_note(topics, unit, middle)}Listed: each "
        f"{middle}'s {PER_MIDDLE_TOPICS} most common {unit}s with at least {MIN_TOPIC_ORGS} organizations, and any other "
        f"{unit} for which the checker named a missing {checked} for at least {MIN_TOPIC_ORGS}.{loose}</p>",
        html_table(full) if len(full) else f"<p>No {unit} reaches {MIN_TOPIC_ORGS} organizations.</p>",
        left_out,
        f"<details><summary>The {len(names_shown)} names the checker gave most often for a missing {checked}, in its own "
        "words</summary>", html_table(names_shown), "</details>"]


# ---------------------------------------------------------------------------
# For the taxonomy: definitions too narrow, and entries that overlap
# ---------------------------------------------------------------------------

def narrow_detail(lines: dict, work: dict, unit: str, page: dict, settings: MappingSettings) -> list[str]:
    """Checked-level entries whose definition leaves out work that almost fits."""
    _, middle, checked = settings.levels
    answers = work["checks"][work["checks"]["answer"] == "partly_specific"]
    in_all = f"(the checker gave this answer {len(answers):,} times in all)"

    # "definition too narrow" answers against the texts each entry matches
    narrow = pd.DataFrame({"near misses": answers.groupby(checked)[UNIT_ID].nunique(), "matched": work["matched_texts"]})
    narrow = narrow.fillna(0).astype(int).rename_axis(checked).reset_index()
    narrow = narrow[narrow["near misses"] >= MIN_NEAR_MISSES]
    narrow["ratio"] = narrow["near misses"] / narrow["matched"].clip(lower=1)
    narrow = narrow.sort_values("ratio", ascending=False)
    worst = narrow[narrow["ratio"] >= MIN_NARROW_RATIO]
    notes = "".join(f" {page['narrow_notes'][name]}" for name in worst[checked] if name in page.get("narrow_notes", {}))
    if len(worst) == 1:
        one = worst.iloc[0]
        text = (f"Only one {checked} clearly is: {one[checked]}, with {one['near misses']} 'definition too narrow' "
                f"answers against {one['matched']} texts it matches.{notes} No other {checked} had more 'too narrow' "
                f"answers than matches {in_all}.")
    elif len(worst):
        text = (f"{len(worst)} {checked}s had more 'definition too narrow' answers than texts they match: "
                + "; ".join(f"{name} ({near} against {matched})" for name, near, matched in
                            zip(worst[checked], worst["near misses"], worst["matched"])) + f".{notes} {in_all}.")
    else:
        text = f"No {checked} had more 'definition too narrow' answers than matches {in_all}."
    html = ["<h3>Definitions too narrow</h3>", f"<p>{text}</p>"]
    if len(narrow):
        table = narrow.round({"ratio": 2}).rename(columns={"matched": "texts matched", "ratio": "near misses per match"})
        html.append(f"<details><summary>Every {checked} with at least {MIN_NEAR_MISSES} 'too narrow' answers</summary>"
                    f"{html_table(table)}</details>")

    # the topics of stopped work an existing entry almost covers, with that entry
    widen = lines["widen"].merge(answers[[UNIT_ID, middle, checked]], on=[UNIT_ID, middle])
    key = [checked, "subject_key"]
    table = widen.groupby(key)["uid"].nunique().rename("organizations").reset_index()
    table = table.merge(example_names(widen, key, work).rename("examples (most funding)").reset_index(), on=key)
    table = table[table["organizations"] >= MIN_NARROW_TOPIC_ORGS].sort_values("organizations", ascending=False)
    if len(table):
        html += [f"<p>{unit.capitalize()}s of stopped work where the checker's closest answer is 'a {checked}'s "
                 f"definition too narrow' and it named no missing {checked}, with the {checked} it said almost fits "
                 f"(at least {MIN_NARROW_TOPIC_ORGS} organizations).</p>",
                 html_table(table.rename(columns={checked: f"{checked} to widen", "subject_key": unit}))]
    return html


def overlapping_pairs(work: dict, settings: MappingSettings) -> pd.DataFrame:
    """Pairs of checked-level entries that share at least MIN_SHARED texts, the most nested first: smaller, larger,
    shared (texts), n_small (the smaller one's texts), inside (shared / n_small) and where (same middle entry or not)."""
    _, middle, checked = settings.levels
    matches = work["paths"].dropna(subset=[checked])[[UNIT_ID, middle, checked]].drop_duplicates()
    pairs = matches.merge(matches, on=UNIT_ID, suffixes=("_a", "_b"))
    pairs = pairs[pairs[f"{checked}_a"] < pairs[f"{checked}_b"]]                # each pair once
    pairs = pairs.groupby([f"{checked}_a", f"{checked}_b", f"{middle}_a", f"{middle}_b"]).size().rename("shared").reset_index()
    pairs = pairs[pairs["shared"] >= MIN_SHARED]

    # the smaller entry of each pair, and how much of it lies inside the other
    a, b = pairs[f"{checked}_a"], pairs[f"{checked}_b"]
    n_a, n_b = a.map(work["matched_texts"]), b.map(work["matched_texts"])
    pairs = pairs.assign(smaller=a.where(n_a <= n_b, b), larger=b.where(n_a <= n_b, a), n_small=np.minimum(n_a, n_b))
    pairs["inside"] = pairs["shared"] / pairs["n_small"]
    pairs["where"] = np.where(pairs[f"{middle}_a"] == pairs[f"{middle}_b"], f"same {middle}", f"different {middle}s")
    pairs = pairs.sort_values("inside", ascending=False)
    return pairs.reset_index(drop=True)


def overlap_detail(all_pairs: pd.DataFrame, settings: MappingSettings) -> list[str]:
    """The chart of the most nested pairs."""
    _, middle, checked = settings.levels
    if all_pairs.empty:
        return [f"<h3>{checked}s that overlap</h3>", f"<p>No pair shares {MIN_SHARED} texts or more.</p>"]
    pairs = all_pairs.head(TOP_PAIRS).copy()
    pairs["label"] = pairs["smaller"] + "  →  " + pairs["larger"]
    pairs["tip"] = [f"{shared} of the {n} texts matched to {small} also match {large} ({100 * inside:.0f}%)"
                    for shared, n, small, large, inside in
                    zip(pairs["shared"], pairs["n_small"], pairs["smaller"], pairs["larger"], pairs["inside"])]
    return [
        f"<h3>{checked}s that overlap</h3>",
        f"<p>Pairs of {checked}s that match the same texts (at least {MIN_SHARED} shared: {len(all_pairs)} pairs, the "
        f"{len(pairs)} most nested shown). Read 'A → B' as: this share of A's texts also match B (A is the smaller). "
        f"Blue: both in the same {middle}; orange: different {middle}s.</p>",
        svg(overlap_chart(pairs, settings))]


def boundary_questions(work: dict, page: dict, settings: MappingSettings) -> list[str]:
    """The project's own questions about where an entry's line falls, with how many organizations are near it."""
    checks, questions = work["checks"], page.get("boundary_questions", [])
    if not questions:
        return []
    near = checks[checks["answer"].isin(["partly_adjacent", "partly_specific"])]
    near = near.groupby(settings.checked_level)["uid"].nunique()
    return [f"<h3>Other questions for {settings.taxonomy_owner}</h3>",
            bullets([f"{name}: {question} ({near.get(name, 0):,} organizations are close to it)" for name, question in questions])]


# ---------------------------------------------------------------------------
# For extraction and for our method
# ---------------------------------------------------------------------------

def better_text_candidates(work: dict, settings: MappingSettings) -> pd.DataFrame:
    """
    Organizations that better text might place. They reach no checked-level entry, and by the checker's answers their
    text is too vague in one of two ways: every stop of theirs is "too vague", or every line of work the checker read is
    vague to both the extraction and the checker. One row per organization, the most funding first.
    """
    top, middle, _ = settings.levels
    lines, paths, checks, stops = work["lines"], work["paths"], work["checks"], work["stops"]
    too_vague = checks[checks["answer"] == "partly_general"]

    every_stop_vague = (stops["answer"] == "partly_general").groupby(stops["uid"]).all()
    checker_view = work["calls"].set_index(UNIT_ID)["text_quality"]
    read = lines[lines[UNIT_ID].isin(checker_view.index)]
    read = read.assign(both_vague=read["specificity"].isin(VAGUE_LINE) & read[UNIT_ID].map(checker_view).isin(VAGUE_TEXT))
    every_line_vague = read.groupby("uid")["both_vague"].all()
    candidates = every_stop_vague[every_stop_vague].index.union(every_line_vague[every_line_vague].index)
    candidates = candidates.difference(work["reaches"])
    # an unanswered question could still place an organization
    candidates = candidates.difference(checks.loc[~checks["answered"], "uid"].unique())

    # where each one's mapping stops
    stops_at = pd.Series("no match", index=candidates)
    stops_at[candidates.isin(paths["uid"])] = f"a {top} only"
    stops_at[candidates.isin(paths.loc[paths[middle].notna(), "uid"])] = f"a {middle}"
    # the lines both call vague
    vague_lines = read[read["both_vague"]].sort_values(["uid", "activity_index"])
    line_text = vague_lines["activity"] + ": " + vague_lines["what_happens"].fillna("")
    table = pd.DataFrame({
        "uid": candidates, "Organization": candidates.map(work["names"]), "Website": candidates.map(work["orgs"]["Website"]),
        "mapping_stops_at": stops_at.to_numpy(), "funding_usd": candidates.map(work["funding"]),
        "every_stop_too_vague": candidates.isin(every_stop_vague[every_stop_vague].index),
        "every_line_read_is_vague": candidates.isin(every_line_vague[every_line_vague].index),
        "lines_of_work": candidates.map(lines.groupby("uid").size()),
        "lines_the_checker_read": candidates.map(read.groupby("uid").size()),
        "vague_lines": candidates.map(line_text.groupby(vague_lines["uid"]).agg(" | ".join)),
        "checker_reason": candidates.map(too_vague.drop_duplicates("uid").set_index("uid")["reason"])})
    return table.sort_values("funding_usd", ascending=False)


def better_text_detail(table: pd.DataFrame, work: dict, settings: MappingSettings) -> list[str]:
    """Where the organizations of better_text_candidates stop, and the largest of them."""
    checked = settings.checked_level
    if table.empty:
        return ["<p>None.</p>"]
    where = "; ".join(f"{n:,} match nothing" if place == "no match" else f"{n:,} stop at {place}"
                      for place, n in table["mapping_stops_at"].value_counts().items())
    funding = table["funding_usd"].sum()
    first = table.head(N_LISTED)
    first = pd.DataFrame({
        "Organization": first["Organization"], "funding ($M, as in our data)": (first["funding_usd"] / 1e6).map("{:,.0f}".format),
        "stops at": first["mapping_stops_at"], "why the checker found it too vague": first["checker_reason"]})
    return [
        f"<p>They reach no {checked}, and either every stop is too vague by the checker's answers, or every line of work the "
        f"checker read is vague to both the extraction and the checker. {where}. Together they hold ${funding / 1e9:,.1f}B, "
        f"{100 * funding / max(work['funding'].sum(), 1):.1f}% of all funding. The full list: <a href='{CANDIDATES_FILE}'>"
        f"{CANDIDATES_FILE}</a>. The largest:</p>", html_table(first)]


def low_scores_detail(low: pd.DataFrame, work: dict, settings: MappingSettings) -> list[str]:
    """The entries Jev most often scored too low, with the subjects of their specific lines of work."""
    top, middle, checked = settings.levels
    n_better, n_new = len(work["better"]), low[UNIT_ID].nunique()
    n_other_level = (work["calls"]["better_id"] != "").sum() - n_better
    table = low.groupby("better")[UNIT_ID].nunique().sort_values(ascending=False).head(TOP_JEV_MISSES)
    table = table.rename_axis(checked).rename("texts").reset_index()

    # what the extraction says about those lines: mostly specific lines point to Jev's question, vague ones to the text
    lines = low[low["kind"] != "description"]
    share = (lines["kind"] == "specific").groupby(lines["better"]).mean()
    subjects = lines[(lines["kind"] == "specific") & lines["subject"].notna()]
    subjects = subjects["subject"].map(subject_key).groupby(subjects["better"]).agg(
        lambda names: "; ".join(f"{name} ({n})" for name, n in names.value_counts().head(5).items()))
    table["of them lines of work"] = table[checked].map(lines.groupby("better")[UNIT_ID].nunique()).fillna(0).astype(int)
    table["specific (extraction)"] = table[checked].map(share.map("{:.0%}".format))
    table["most common subjects of the specific lines"] = table[checked].map(subjects)
    other_level = (f"; in {n_other_level:,} more it named a {top} or {middle}, not counted here" if n_other_level else "")
    return [
        f"<p>The checker named a better {checked} in {n_better:,} texts, but in {n_better - n_new:,} the mapping had matched "
        f"it already{other_level}. Rewording these {checked}s' questions would mean re-scoring them with Jev; no new labels "
        "are needed. Where most of the lines are specific, their subjects show the kind of work the question misses; where "
        "most name only an area, better text is the likelier fix.</p>", html_table(table)]


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------

def load_work(folder: Path, settings: MappingSettings) -> dict:
    """What every section reads: stopped_work.load_stopped_work, with the tables several sections need."""
    checked = settings.checked_level
    work = load_stopped_work(folder, settings)
    orgs = read_table(folder, work["record"]["files"]["orgs"]).set_index("uid")
    # "" stands for: Jev scored no entry high enough for the checker to read
    stops = find_stops(work["paths"], work["checks"], ["uid"], settings).fillna({"answer": ""})
    for name in ["stopped", "topic_lines"]:
        work[name] = work[name].fillna({"answer": ""})
    reached = work["paths"].dropna(subset=[checked])
    calls = work["checks"][work["checks"]["answered"]].drop_duplicates(UNIT_ID)       # one row per text the checker read
    entry_name = work["nodes"].query("level == @checked").set_index("node_id")[checked]
    return {**work, "orgs": orgs, "names": orgs["Organization"], "funding": orgs["Funding"].fillna(0),
            "lines": work["units"][work["units"]["unit_kind"] == "line of work"],
            "stops": stops.assign(reason=stops["answer"].map(stop_reasons(settings))),
            "reaches": reached["uid"].unique(), "reaching_texts": set(reached[UNIT_ID]),
            "matched_texts": reached.groupby(checked)[UNIT_ID].nunique(), "calls": calls,
            # texts for which the checker named another checked-level entry as a better fit
            "better": calls.assign(better=calls["better_id"].map(entry_name)).dropna(subset=["better"])[[UNIT_ID, "better"]]}


def unfinished_notice(work: dict, settings: MappingSettings) -> str:
    """The box at the top while texts wait for the checker's answer; "" when every text has one."""
    checks, stops = work["checks"], work["stops"]
    n_texts, n_read = checks[UNIT_ID].nunique(), len(work["calls"])
    if n_read == n_texts:
        return ""
    return (f"<div class='notice'><b>Not final: the checker hasn't finished.</b> {n_texts - n_read:,} of its {n_texts:,} "
            f"texts have no answer. A {settings.checked_level} without an answer counts as not matched, so some "
            f"stops below may go deeper once it has one. {stops['waiting'].sum():,} stops are left out of the "
            "reasons, the topics and the lists for this. Finish the run, then build this report again.</div>")


def terms_box(work: dict, test: dict, settings: MappingSettings) -> str:
    """The words this page uses."""
    _, middle, checked = settings.levels
    low, high = settings.check_band
    return (
        "<div class='terms'><b>Words used on this page.</b> "
        "<b>Text:</b> a line of work (one kind of work an organization does, extracted by an AI model from its "
        "website or description) or an organization's short description. "
        "<b>Jev:</b> a fast scoring model that answers one yes-or-no question per taxonomy entry (written from its "
        "definition) and gives the probability of yes. "
        f"<b>Match:</b> the mapping assigns an entry to a text: for a {checked}, Jev {high:g} or more, or a yes from "
        f"the checker. <b>Stops at a {middle}:</b> the work matches a {middle} but no {checked} under it. "
        f"<b>Checker:</b> an AI model ({model_name(settings.checker_model)}) that reads the {checked}s Jev scored "
        f"{low:g} to {high:g} and says yes, no, or why not quite: the text is too vague; the {checked}'s definition "
        f"is too narrow; or the work is related but not the {checked}'s purpose. It can also name a {checked} the "
        "taxonomy lacks, or a better one it wasn't asked about. "
        f"<b>Labeller:</b> a stronger AI model ({model_name(test['record']['model'])}) whose answers on a test "
        f"sample of {len(test['orgs']):,} organizations are our reference. <b>For {settings.taxonomy_owner}</b>: "
        f"about the taxonomy; <b>for {METHOD_OWNER}</b>: about the extraction and our method.</div>")


def build_report(folder: Path, out_folder: Path, settings: MappingSettings, page: dict) -> Path:
    """
    Write Report 4 for one run, and the list of organizations to try better text for.

    Parameters:
        folder: The run's folder. Its record names the test sample's labels ("label_runs").
        out_folder: Where the page and the list go.
        settings: The taxonomy's settings.
        page: The project's own words for this run, all optional: "progress_url"; "boundary_questions", a list of
            (entry, question for the taxonomy's owner); "narrow_notes", entry -> what the checker's reasons say about its
            too narrow definition.

    Returns:
        The page's path.
    """
    top, middle, checked = settings.levels
    work = load_work(folder, settings)
    record, topics = work["record"], load_topics(folder)
    test = load_test_sample(record["label_runs"]["test"], settings)
    n_all, n_test, stops = len(work["orgs"]), len(test["orgs"]), work["stops"]
    has_topics = topics["topics"] is not None

    # specific work without a checked-level entry
    lines = split_topic_lines(work, topics["topics"], settings)
    table, all_topics = specific_work_table(work, lines["missing"], settings), count_topics(lines, settings)
    # the labeller's view of the test organizations' stops
    sample = stops[stops["uid"].isin(test["orgs"]) & ~stops["waiting"]]
    verdicts = label_verdicts(sample, test, settings)
    tested = tested_stops(sample, verdicts, test, n_all)
    # entries that overlap
    pairs = overlapping_pairs(work, settings)
    nested = pairs[pairs["inside"] >= MIN_NESTED]
    matched = work["paths"].dropna(subset=[checked]).drop_duplicates([UNIT_ID, checked])
    share_several = 100 * (matched.groupby(UNIT_ID).size() > 1).mean()
    # entries Jev scores too low, and organizations to find better text for
    low = scored_too_low(work, settings)
    better_text = better_text_candidates(work, settings)
    Path(out_folder).mkdir(parents=True, exist_ok=True)
    better_text.to_csv(Path(out_folder) / CANDIDATES_FILE, index=False)
    print(f"Wrote {Path(out_folder) / CANDIDATES_FILE} ({len(better_text):,} organizations)")

    n_stop, n_stop_elsewhere = stops["uid"].nunique(), stops.loc[stops["uid"].isin(work["reaches"]), "uid"].nunique()
    subtitle = (f"Based on the mapping of {n_all:,} organizations. {n_stop:,} of "
                f"them ({100 * n_stop / n_all:.0f}%) have some work that matches a {middle} but no {checked} under it. "
                f"Of these, {n_stop_elsewhere:,} still match a {checked} with their other work.")
    # the checker can name a missing entry only for work it has read
    unread = (stops["answer"] == "").groupby(stops[middle]).mean()
    unread = ", ".join(unread[unread > 0.5].index)
    unread_note = (f" It read less than half of the work that stops in: {escape(unread)} (Jev scored no {checked} there high "
                   "enough), so a 0 there says little." if unread else "")
    folds = [
        more("Words used here, and how these numbers were made", [
            terms_box(work, test, settings),
            f"<p>The three topics under each {middle} are the subjects of its specific work for which the checker named a "
            f"missing {checked} most often. The checker can only name one for work it has read.{unread_note} Matches are "
            f"counted as the rule made them, before the export moves stopped texts down to an entry their organization "
            f"reached. {settings.deepest_level_plural} are not covered.</p>"]),
        more(f"Every {'topic' if has_topics else 'subject'}, with examples", topics_detail(all_topics, lines, topics, work, settings)),
        more(f"Where work stops, by {middle}", stops_detail(work, settings)),
        more(f"The {len(better_text):,} organizations to find better text for", better_text_detail(better_text, work, settings)),
        more(f"More on the {checked}s that Jev scores too low", low_scores_detail(low, work, settings)),
        more(f"Definitions that are too narrow, and {checked}s that overlap", [
            *narrow_detail(lines, work, "topic" if has_topics else "subject", page, settings), *overlap_detail(pairs, settings),
            *boundary_questions(work, page, settings)])]

    html = [
        back_link(page.get("progress_url")),
        f"<h1>{settings.project}: what could be improved in the taxonomy and the mapping</h1>", f"<p class='sub'>{subtitle}</p>",
        unfinished_notice(work, settings),
        improvement_tiles(work, lines["missing"], len(nested), len(better_text), tested, n_test, low, settings),
        *specific_work_section(table, all_topics, sample, verdicts, lines["missing"], test, settings),
        top_only_question(work["paths"], settings),
        *overlap_overview(nested, share_several, settings),
        *reasons_section(sample, verdicts, n_test, settings),
        *low_scores_section(low, settings),
        *cautions(sample, verdicts, tested, len(better_text), has_topics, settings),
        "<h2>More detail</h2>", *folds,
        "<p class='sub' style='margin-top:28px'>Written by <code>improvement_report.py</code> (vdl-tools) from stored "
        "results; no new AI calls.</p>"]
    search = ("Improvement suggestions report for mapping organizations to a taxonomy: five headline numbers, where specific "
              "work has no entry, entries that overlap, why work stops short, and entries scored too low, as horizontal "
              "bars. Detail opens on click.")
    return write_page(html, f"Report 4: improvement suggestions ({settings.project})", search, out_folder, PAGE_FILE,
                      style=NOTICE_STYLE + HEADLINE_STYLE + FIVE_TILES_STYLE)
