"""
Report 4: what could be improved
================================

From one finished run, for the taxonomy's owner and for our method:

1. Where the mapping stops above the checked level, and why (the checker's closest answer; on the test sample, the
   labeller's view of the same stops).
2. For the taxonomy: likely missing entries, definitions that are too narrow, entries that overlap.
3. For extraction and our method: texts that are too vague, and questions Jev scores too low.
4. Every suggestion in one table, ranked by how many signals agree.

Each section returns its sentence for the summary, its part of the page, and its rows of the table in 4.
``subject_topics.py`` groups the subjects of stopped work into topics first; without them, subjects count as written.

No paid calls. Moved from oneearth/jev/solutions/improvement_report.py.
"""

import json
from html import escape
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.cluster.hierarchy import fcluster, linkage

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.error_groups import ANSWER_COLORS
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.improvement_charts import (
    label_colors,
    overlap_chart,
    stop_chart,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import load_test_sample
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import (
    NOTICE_STYLE,
    back_link,
    bullets,
    html_table,
    model_name,
    svg,
    write_page,
)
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
METHOD_OWNER = "VDL"         # who receives the suggestions about extraction and our method
STRENGTHS = ["strong", "check", "question"]     # the order of the table in section 4

MIN_GAPS = 10                # fewer real gaps than this on the test sample are too few to say where they sit
# topics
PER_MIDDLE_TOPICS = 5        # the most common topics listed for each middle entry
BROAD_TOPIC = 50             # a topic with more different subjects than this is flagged as loose
MERGE_SIMILARITY = 0.75      # topics at least this alike (cosine) become one suggestion
N_NAMED_SHOWN = 30           # the checker's own names for a missing entry shown
N_EXAMPLES = 3               # example organizations per topic
# definitions too narrow
MIN_NARROW_TOPIC_ORGS = 5    # a topic needs this many organizations to be listed
MIN_NEAR_MISSES = 10         # an entry needs this many "definition too narrow" answers to be listed
MIN_NARROW_RATIO = 1.0       # suggested when those answers are at least this many per matched text
# overlaps
MIN_SHARED = 20              # two entries need this many shared texts to be listed
TOP_PAIRS = 12               # pairs shown
MIN_NESTED = 0.6             # suggested when this share of the smaller one's texts match the other too
# our method
N_LISTED = 8                 # organizations shown in the two lists of vague text
TOP_JEV_MISSES = 10          # entries shown where Jev scored the better fit too low

VAGUE_LINE = ["area_only", "no_subject"]        # the extraction's labels for a line that names no specific work
VAGUE_TEXT = ["generic", "too_thin"]            # the checker's words for a text that says too little


# ---------------------------------------------------------------------------
# Words for numbers
# ---------------------------------------------------------------------------

def share_word(k: int, n: int) -> str:
    """A plain word for k out of n, to start a sentence such as "Nearly all real gaps ..."."""
    if n == 0 or k == 0:
        return "None of the"
    share = k / n
    if share == 1:
        return "All"
    if share == 0.5:
        return "Half of the"
    return "Nearly all" if share >= 0.85 else "Most" if share > 0.5 else "Some"


def how_often(k: int, n: int) -> str:
    """A plain word for how often k out of n happens."""
    if n == 0 or k == 0:
        return "never"
    for below, word in [(0.05, "almost never"), (0.2, "rarely"), (0.5, "sometimes"), (0.85, "often"), (1, "almost always")]:
        if k / n < below:
            return word
    return "always"


def percent(x: float, of: float) -> str:
    """x as a percentage of ``of``."""
    return f"{100 * x / of:.1f}%"


def dollars(x: float) -> str:
    """Dollars in millions or billions."""
    return f"${x / 1e9:,.1f}B" if x >= 1e9 else f"${x / 1e6:,.0f}M"


def suggestion(strength: str, owner: str, action: str, text: str, where: str, n: int = 0, **columns: str) -> dict:
    """One row of the table in section 4; ``n`` only sets its place there."""
    return {"strength": strength, "for": owner, "action": action, "suggestion": text, "where": where, "n": n, **columns}


# ---------------------------------------------------------------------------
# 1. Where the mapping stops, and why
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


def stops_section(work: dict, test: dict, settings: MappingSettings) -> tuple[str, list[str], list[dict]]:
    """Which organizations' work stops above the checked level, the checker's reason and the labeller's view."""
    top, middle, checked = settings.levels
    owner, low = settings.taxonomy_owner, settings.check_band[0]
    paths, stops = work["paths"], work["stops"]
    reasons = stop_reasons(settings)
    entry = [top, middle]

    n_orgs = stops["uid"].nunique()
    n_reach = stops.loc[stops["uid"].isin(work["reaches"]), "uid"].nunique()
    # a stop with an unanswered question may still reach an entry, so it has no reason yet
    waiting, answered = stops[stops["waiting"]], stops[~stops["waiting"]]

    # the chart: organizations per middle entry and reason, for the entries with the most stops
    totals = answered.groupby(entry)["uid"].nunique().sort_values(ascending=False).rename("stops")
    shown = totals.head(settings.middle_entries_shown)
    chart = answered.groupby([*entry, "reason"])["uid"].nunique().rename("n").reset_index().merge(shown, on=entry)
    chart["total"] = chart.merge(paths.groupby(entry)["uid"].nunique().rename("total"), on=entry)["total"]
    chart["label"] = chart[middle] + " (" + chart["stops"].map("{:,}".format) + ")"
    shown_text = (f"all {len(totals)} {middle}s that have one" if len(shown) == len(totals)
                  else f"the {len(shown)} {middle}s with the most (of {len(totals)})")
    reason_colors = {name: ANSWER_COLORS.get(answer, "#e6e9ed") for answer, name in reasons.items()}
    by_reason = answered.groupby("reason")["uid"].nunique().reindex(list(reasons.values()), fill_value=0)

    # stops that include one of the organization's core lines of work
    prominence = work["units"].set_index(UNIT_ID)["prominence"]
    core = work["stopped"][work["stopped"][UNIT_ID].map(prominence) == "core"]
    n_core = len(answered.merge(core[["uid", *entry]].drop_duplicates(), on=["uid", *entry]))

    # organizations that match a top-level entry and nothing under it
    goes_deeper = paths.groupby(["uid", top])[middle].apply(lambda names: names.notna().any())
    top_only = goes_deeper[~goes_deeper].reset_index()[top].value_counts()

    # the labeller's view, on the test sample
    in_sample = stops[stops["uid"].isin(test["orgs"])]
    sample = in_sample[~in_sample["waiting"]]
    verdicts = label_verdicts(sample, test, settings)
    share = verdicts.value_counts(normalize=True)
    verdict_names = {
        "wrong": f"the {middle} itself is wrong", "missed": f"a {checked} under it fits: the mapping missed it",
        "partly_general": "the labeller stops too: text too vague",
        "no": f"the labeller stops too: no {checked} fits (a gap)",
        "partly_adjacent": f"the labeller stops too: related work, not a {checked}'s purpose",
        "partly_specific": f"the labeller stops too: a {checked}'s definition too narrow"}
    share = share.reindex(list(verdict_names), fill_value=0)
    vague, gap = share["partly_general"], share["no"]
    confirmed = share[ANSWERS_BY_CLOSENESS].sum()
    # real gaps: where Jev found nothing close, and where the checker called the text too vague
    is_gap, unread, too_vague = verdicts == "no", sample["answer"] == "", sample["answer"] == "partly_general"
    n_gaps, n_gaps_unread, n_gaps_vague = is_gap.sum(), (is_gap & unread).sum(), (is_gap & too_vague).sum()
    few = f", but {n_gaps} {'is' if n_gaps == 1 else 'are'} too few to read" if n_gaps < MIN_GAPS else ""

    headline = (f"More stops come from vague text than from missing {checked}s" if vague > gap
                else f"More stops point to missing {checked}s than to vague text")
    waiting_note = (f" {len(waiting):,} of their {len(stops):,} stops (at {waiting['uid'].nunique():,} "
                    "organizations) touch "
                    "a checker question with no answer and are left out of the reasons." if len(waiting) else "")
    summary = (
        f"<b>{headline}.</b> {n_orgs:,} organizations have work that fits a {middle} but no {checked} under it "
        f"({n_reach:,} of them reach a {checked} with other work).{waiting_note} On the test sample, the labeller "
        f"agrees no {checked} can be chosen in {100 * confirmed:.0f}% of the {len(sample)} answered stops, but "
        f"{'mostly' if vague > confirmed / 2 else 'partly'} because the text is too vague ({100 * vague:.0f}% of all "
        f"cases); {'only ' if gap < vague else ''}{100 * gap:.0f}% point to a missing {checked}. In "
        f"{100 * share['wrong']:.0f}% the {middle} itself is wrong, and in {100 * share['missed']:.0f}% the mapping "
        f"missed a {checked} that fits. {share_word(n_gaps_unread, n_gaps)} real gaps ({n_gaps_unread} of {n_gaps}) "
        f"are where Jev scored no {checked} close{few}.")
    html = [
        "<h2>1. Where the mapping stops, and why</h2>",
        f"<p>{n_orgs:,} organizations stop at a {middle} at least once ({len(stops):,} organization–{middle} "
        f"stops). {len(waiting):,} of the stops touch a checker call with no answer yet and are left out here; "
        f"the chart shows the other {len(answered):,} ({answered['uid'].nunique():,} organizations), at {shown_text}, "
        f"coloured by the checker's closest answer on that {middle}'s {checked}s. Lightest grey: no {checked} under "
        f"the {middle} scored {low:g} or more, so the checker never looked; these are the likeliest places for a "
        f"missing {checked}, or for a {checked} whose Jev question is worded too narrowly. Left: number of "
        f"organizations. Right: the same, as a share of all organizations matched to the {middle} (stopped there or "
        f"reaching a {checked} under it).</p>",
        f"<p class='sub'>{middle}s grouped by {top}: "
        + " · ".join(f"<b style='color:{color}'>{escape(name)}</b>" for name, color in label_colors(chart, settings).items())
        + "</p>",
        svg(stop_chart(chart, reason_colors, settings)),
        "<p>By the checker's closest answer, all answered stops: "
        + "; ".join(f"{reason} {n:,}" for reason, n in by_reason.items()) + " organizations.</p>",
        f"<p><b>Core work only.</b> The extraction labels each line of work as core, secondary or minor work for the "
        f"organization. {n_core:,} of the {len(answered):,} answered stops include a core line of work "
        f"({n_core / max(len(answered), 1):.0%}).</p>",
        *([f"<p>Also, {top_only.iloc[0]:,} organizations match {escape(top_only.index[0])} but none of its {middle}s "
           f"(the {top} where most organizations stop like this; {top_only.sum():,} organization–{top} pairs in "
           "all).</p>"]
          if len(top_only) else []),
        f"<p><b>What the labeller says about these stops</b> ({len(sample)} answered stops among the "
        f"{len(test['orgs']):,} test organizations; {len(in_sample) - len(sample)} more wait for the checker):</p>",
        bullets([f"{verdict_names[key]}: {100 * value:.0f}%"
                 for key, value in share.sort_values(ascending=False, kind="stable").items()]),
        f"<p>{share_word(n_gaps_unread, n_gaps)} real gaps ({n_gaps_unread} of {n_gaps}"
        f"{', too few to read' if n_gaps < MIN_GAPS else ''}) are in the grey group, where no {checked} scored close; "
        f"there, about 1 in {round(unread.sum() / max(n_gaps_unread, 1))} stops is a real gap ({n_gaps_unread} of "
        f"{unread.sum()}). Stops the checker called too vague {how_often(n_gaps_vague, too_vague.sum())} are "
        f"({n_gaps_vague} of {too_vague.sum()}). So the full-run counts below show where to look; on the test "
        f"sample, {n_gaps} of the {len(sample)} stops are real gaps.</p>"]
    rows = [suggestion("question", owner, "decide", f"whether work that matches {top_only.index[0]} but none of its "
                       f"{middle}s needs a {middle}", top, top_only.iloc[0], organizations=f"{top_only.iloc[0]:,}")
            ] if len(top_only) else []
    return summary, html, rows


# ---------------------------------------------------------------------------
# 2. For the taxonomy: likely missing entries
# ---------------------------------------------------------------------------

def load_topics(folder: Path) -> dict:
    """What subject_topics.py wrote for this run: "topics" and "vectors" (None if not made) and "quote" (or None)."""
    topics_folder = Path(folder) / TOPICS_FOLDER

    def read(name):
        return pd.read_parquet(topics_folder / name) if (topics_folder / name).exists() else None
    quote_file = topics_folder / "quote.json"
    topics = read("topics.parquet")
    return {"topics": None if topics is None else topics.dropna(subset=["topic"]), "vectors": read("topic_vectors.parquet"),
            "quote": json.loads(quote_file.read_text()) if quote_file.exists() else None}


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


def merge_alike(strong: pd.DataFrame, vectors: pd.DataFrame | None, middle: str) -> pd.Series:
    """A group number per strong topic: topics of one middle entry that say nearly the same share a number."""
    group = pd.Series([str(i) for i in range(len(strong))], index=strong.index, dtype=object)
    if vectors is None:
        return group
    vector_of = vectors.set_index([middle, "topic"])["vector"].to_dict()
    for middle_name, topics in strong.groupby(middle):
        keys = [(middle_name, topic) for topic in topics["subject_key"]]
        if len(keys) < 2 or not all(key in vector_of for key in keys):
            continue
        matrix = np.vstack([vector_of[key] for key in keys])
        distance = np.clip(1 - matrix @ matrix.T, 0, None)[np.triu_indices(len(keys), 1)]
        # "complete": every two topics of a group are this alike, so similar topics don't chain
        parts = fcluster(linkage(distance, method="complete"), t=1 - MERGE_SIMILARITY, criterion="distance")
        group.loc[topics.index] = [f"{middle_name}#{part}" for part in parts]
    return group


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


def missing_section(lines: dict, topics: dict, work: dict, settings: MappingSettings) -> tuple[str, list[str], list[dict]]:
    """Topics of stopped work that may need a checked-level entry of their own."""
    _, middle, checked = settings.levels
    owner, missing, named = settings.taxonomy_owner, lines["missing"], lines["named"]
    has_topics = topics["topics"] is not None
    unit = "topic" if has_topics else "subject"
    key = ["subject_key", middle]

    # organizations per topic, and how many of them the checker itself named a missing entry for
    all_topics = missing.groupby(key)["uid"].nunique().rename("organizations").reset_index()
    all_topics = all_topics.sort_values("organizations", ascending=False)
    topic_names = missing.merge(named[[UNIT_ID, "name"]], on=UNIT_ID).drop_duplicates([*key, "uid", "name"])
    n_named = topic_names.groupby(key)["uid"].nunique().rename("named").reset_index()
    all_topics = all_topics.merge(n_named, on=key, how="left").fillna({"named": 0}).astype({"named": int})

    # listed: each middle entry's most common topics, and any topic the checker often named an entry for
    enough = all_topics[all_topics["organizations"] >= MIN_TOPIC_ORGS]
    is_common = enough.groupby(middle).cumcount() < PER_MIDDLE_TOPICS
    listed = enough[is_common | (enough["named"] >= MIN_TOPIC_ORGS)]
    entry_size = missing.groupby(middle)["uid"].nunique()
    listed = (listed.assign(size=listed[middle].map(entry_size))
              .sort_values(["size", "organizations"], ascending=False).drop(columns="size"))

    # the short table: one row per middle entry
    texts = listed["subject_key"] + " (" + listed["organizations"].astype(str) + " / " + listed["named"].astype(str) + ")"
    column = f"top {unit}s (organizations / the checker named a missing {checked} for)"
    short = texts.groupby(listed[middle], sort=False).agg("; ".join).rename(column).reset_index()
    short.insert(1, "organizations with stopped work", short[middle].map(entry_size))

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
                    f"({percent(n_elsewhere, n_lines)}) that also match a {checked} under another {middle}: the work "
                    f"has a {checked} already, and only this {middle} stops ({lines['n_orgs_elsewhere_only']:,} "
                    "organizations drop out entirely)")
        if settings.leave_out_better_existing:
            left_out += (f"; and {lines['n_better']:,} of the other {lines['n_left']:,} for which the checker named an existing "
                         f"{checked} as a better fit (one Jev scored too low to ask about; see For our method)")
        left_out += ".</p>"
    else:
        left_out = (f"<p>{n_elsewhere:,} of these {n_lines:,} stopped lines of work "
                    f"({percent(n_elsewhere, n_lines)}) also match a {checked} under another {middle}: the work has "
                    f"a {checked} already, and only this {middle} stops. They are kept in the counts; the full table "
                    f"shows how many each {unit} has.</p>")
    name_counts = named.groupby("name")["uid"].nunique().sort_values(ascending=False)
    names_shown = name_counts.head(N_NAMED_SHOWN)
    n_narrow_orgs, n_named_orgs = lines["widen"]["uid"].nunique(), named["uid"].nunique()

    def listing(rows):
        return "; ".join(f"{name} in {entry} ({n:,})" for name, entry, n in
                         zip(rows["subject_key"], rows[middle], rows["organizations"]))
    unit_words = "topics" if has_topics else "subjects (as written; the topics aren't made yet)"
    summary = (f"<b>For the taxonomy ({owner}): {unit_words} that may need a {checked}</b> (the extraction's own "
               f"subject of specific work that stops at a {middle} and isn't called too vague; organizations): "
               f"{listing(all_topics.head(3))}. Next: {listing(all_topics.iloc[3:8])}.")
    html = [
        f"<h3>Likely missing {checked}s</h3>",
        f"<p><b>The aim:</b> {checked}s that could be added to a {middle} so it reflects the work organizations "
        f"actually do there. Work that already has a {checked} elsewhere (it matches one, or the checker named an "
        f"existing one as a better fit) is left out: for that work the {middle} match is the problem, not a missing "
        f"{checked}.</p>" if settings.leave_out_placed_elsewhere and settings.leave_out_better_existing else "",
        f"<p>The extraction writes a short subject for each line of work. Here: the subjects of lines of work that "
        f"match a {middle} but no {checked} under it, that the extraction calls specific and the checker doesn't call "
        f"too vague ({lines['n_orgs']:,} organizations). Left out: {n_narrow_orgs:,} organizations whose closest "
        f"answer is 'a {checked}'s definition too narrow' and for whom the checker named no missing {checked}; they "
        "point at an existing one to widen and are listed under Definitions too narrow. "
        f"{topics_note(topics, unit, middle)}Each {middle}'s {PER_MIDDLE_TOPICS} most common {unit}s (with at least "
        f"{MIN_TOPIC_ORGS} organizations each), plus any {unit} for which the checker named a missing {checked} for "
        f"at least {MIN_TOPIC_ORGS} organizations; {middle}s with the most such organizations first. A common {unit} "
        f"is a place to look, not proof that one is missing: read the examples (open the full table below).{loose}</p>",
        html_table(short) if len(short) else f"<p>No {unit} reaches {MIN_TOPIC_ORGS} organizations.</p>",
        left_out,
        f"<details><summary>Each {unit} with examples</summary>", html_table(full), "</details>",
        f"<p>The checker also named a missing {checked} for {n_named_orgs:,} organizations, in its own words "
        f"({len(name_counts):,} different names as written, so near-synonyms count apart). The tables above join "
        "these by line of work: the checker named one on a line of work counted above for "
        f"{topic_names['uid'].nunique():,} of the {n_named_orgs:,} organizations (the tables show each {middle}'s "
        f"largest {unit}s only). Its other names come from texts left out of the counts (descriptions, vague lines, "
        f"lines that reached a {checked}).</p>",
        f"<details><summary>The {N_NAMED_SHOWN} names the checker gave most often (organizations)</summary>"
        + html_table(names_shown.rename_axis("name the checker gave").rename("organizations").reset_index()) + "</details>"]

    # suggestions: a topic both the extraction and the checker point to is a strong one
    strong = listed[listed["named"] >= MIN_TOPIC_ORGS]
    others = listed.drop(strong.index)
    rows = []
    for _, group in strong.groupby(merge_alike(strong, topics["vectors"], middle), sort=False):
        orgs = missing.merge(group[key], on=key)["uid"].unique()
        n_group_named = topic_names.merge(group[key], on=key)["uid"].nunique()
        rows.append(suggestion("strong", owner, f"add a {checked}", " / ".join(group["subject_key"]), group[middle].iloc[0],
                               len(orgs), organizations=f"{len(orgs):,}", funding=dollars(work["funding"].loc[orgs].sum()),
                               **{"checker named one": f"{n_group_named:,}"}))
    if len(others):
        n_orgs = missing.merge(others[key], on=key)["uid"].nunique()
        largest = others.sort_values("organizations", ascending=False).head(3)
        largest = "; ".join(f"{name} ({n:,})" for name, n in zip(largest["subject_key"], largest["organizations"]))
        rows.append(suggestion("check", owner, f"read the {unit}s", f"the other {len(others)} {unit}s in section 2 (largest: "
                               f"{largest})", f"{others[middle].nunique()} {middle}s", n_orgs, organizations=f"{n_orgs:,}"))
    return summary, html, rows


# ---------------------------------------------------------------------------
# 2. For the taxonomy: definitions too narrow, and entries that overlap
# ---------------------------------------------------------------------------

def narrow_section(lines: dict, work: dict, unit: str, page: dict, settings: MappingSettings) -> tuple[list[str], list[dict]]:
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
    to_widen = sorted(set(worst[checked]) | set(table[checked]))
    rows = [suggestion("check", settings.taxonomy_owner, "widen the definition", ", ".join(to_widen), f"{checked}s")
            ] if to_widen else []
    return html, rows


def overlap_section(work: dict, settings: MappingSettings) -> tuple[list[str], list[dict]]:
    """Pairs of checked-level entries that match the same texts."""
    _, middle, checked = settings.levels
    owner = settings.taxonomy_owner
    matches = work["paths"].dropna(subset=[checked])[[UNIT_ID, middle, checked]].drop_duplicates()
    pairs = matches.merge(matches, on=UNIT_ID, suffixes=("_a", "_b"))
    pairs = pairs[pairs[f"{checked}_a"] < pairs[f"{checked}_b"]]                # each pair once
    pairs = pairs.groupby([f"{checked}_a", f"{checked}_b", f"{middle}_a", f"{middle}_b"]).size().rename("shared").reset_index()
    pairs = pairs[pairs["shared"] >= MIN_SHARED]
    n_pairs = len(pairs)

    # the smaller entry of each pair, and how much of it lies inside the other
    a, b = pairs[f"{checked}_a"], pairs[f"{checked}_b"]
    n_a, n_b = a.map(work["matched_texts"]), b.map(work["matched_texts"])
    pairs = pairs.assign(smaller=a.where(n_a <= n_b, b), larger=b.where(n_a <= n_b, a), n_small=np.minimum(n_a, n_b))
    pairs["inside"] = pairs["shared"] / pairs["n_small"]
    pairs["where"] = np.where(pairs[f"{middle}_a"] == pairs[f"{middle}_b"], f"same {middle}", f"different {middle}s")
    pairs = pairs.sort_values("inside", ascending=False).head(TOP_PAIRS)
    pairs["label"] = pairs["smaller"] + "  →  " + pairs["larger"]
    pairs["tip"] = [f"{shared} of the {n} texts matched to {small} also match {large} ({100 * inside:.0f}%)"
                    for shared, n, small, large, inside in
                    zip(pairs["shared"], pairs["n_small"], pairs["smaller"], pairs["larger"], pairs["inside"])]
    nested = pairs[pairs["inside"] >= MIN_NESTED]
    html = [
        f"<h3>{checked}s that overlap</h3>",
        f"<p>Pairs of {checked}s that match the same texts (at least {MIN_SHARED} shared; {n_pairs} pairs, the "
        f"{len(pairs)} most nested shown). Read 'A → B' as: this share of A's texts also match B (A is the smaller). "
        f"Blue: both in the same {middle}; orange: different {middle}s. More than one {checked} can fit a text, so "
        f"overlap is not an error; but where most of A's work also matches B ({100 * MIN_NESTED:.0f}% or more; "
        f"{len(nested)} pairs), the table at the end suggests asking {owner} to say how they differ, or whether A is "
        "part of B.</p>",
        svg(overlap_chart(pairs, settings)) if len(pairs) else "<p>No pair shares that many texts.</p>"]
    rows = [suggestion("question", owner, "say how they differ",
                       "; ".join(f"{small} / {large}" for small, large in zip(nested["smaller"], nested["larger"])),
                       f"{len(nested)} overlapping pairs")] if len(nested) else []
    return html, rows


def boundary_rows(work: dict, page: dict, settings: MappingSettings) -> list[dict]:
    """The project's own questions about where an entry's line falls, with how many organizations are near it."""
    checks, checked = work["checks"], settings.checked_level
    near = checks[checks["answer"].isin(["partly_adjacent", "partly_specific"])].groupby(checked)["uid"].nunique()
    return [suggestion("question", settings.taxonomy_owner, "decide", question, name, near.get(name, 0),
                       organizations=f"{near.get(name, 0):,}") for name, question in page.get("boundary_questions", [])]


# ---------------------------------------------------------------------------
# 3. For extraction and for our method
# ---------------------------------------------------------------------------

def better_text_candidates(work: dict, settings: MappingSettings) -> dict:
    """
    Organizations that better text might place: they reach no checked-level entry, and both the extraction and the
    checker call every line of theirs the checker read vague.

    Returns:
        dict with "table" (one row per organization, the most funding first), "activity" (one such line of each) and
        "n_waiting" (organizations left off because a question about them has no answer).
    """
    top, middle, _ = settings.levels
    lines, paths, checks = work["lines"], work["paths"], work["checks"]
    checker_view = work["calls"].set_index(UNIT_ID)["text_quality"]
    read = lines[lines[UNIT_ID].isin(checker_view.index)]
    read = read.assign(both_vague=read["specificity"].isin(VAGUE_LINE) & read[UNIT_ID].map(checker_view).isin(VAGUE_TEXT))
    all_vague = read.groupby("uid")["both_vague"].all()
    candidates = all_vague[all_vague].index.difference(work["reaches"])
    waiting = candidates.intersection(checks.loc[~checks["answered"], "uid"].unique())
    candidates = candidates.difference(waiting)

    # where each one's mapping stops
    stops_at = pd.Series("no match", index=candidates)
    stops_at[candidates.isin(paths["uid"])] = f"a {top} only"
    stops_at[candidates.isin(paths.loc[paths[middle].notna(), "uid"])] = f"a {middle}"
    # the lines both call vague, and one of the checker's reasons
    vague_lines = read[read["both_vague"]].sort_values(["uid", "activity_index"])
    line_text = vague_lines["activity"] + ": " + vague_lines["what_happens"].fillna("")
    reasons = checks[checks[UNIT_ID].isin(vague_lines[UNIT_ID]) & (checks["answer"] == "partly_general")]
    table = pd.DataFrame({
        "uid": candidates, "Organization": candidates.map(work["names"]), "Website": candidates.map(work["orgs"]["Website"]),
        "mapping_stops_at": stops_at.to_numpy(), "funding_usd": candidates.map(work["funding"]),
        "lines_of_work": candidates.map(lines.groupby("uid").size()),
        "lines_the_checker_read": candidates.map(read.groupby("uid").size()),
        "vague_lines": candidates.map(line_text.groupby(vague_lines["uid"]).agg(" | ".join)),
        "checker_reason": candidates.map(reasons.drop_duplicates("uid").set_index("uid")["reason"])})
    return {"table": table.sort_values("funding_usd", ascending=False), "n_waiting": len(waiting),
            "activity": vague_lines.drop_duplicates("uid").set_index("uid")["activity"],
            "read": read["uid"].unique()}


def vague_section(work: dict, out_folder: Path, settings: MappingSettings) -> tuple[str, list[str], list[dict]]:
    """Organizations the mapping can't place because their text says too little. Writes the list to try better text for."""
    top, middle, checked = settings.levels
    stops, checks, lines, funding = work["stops"], work["checks"], work["lines"], work["funding"]
    all_funding, n_all = funding.sum(), len(funding)
    in_millions = "funding ($M, as in our data)"

    # organizations whose every stop is "too vague"
    only_vague = ((stops["answer"] == "partly_general") & ~stops["waiting"]).groupby(stops["uid"]).all()
    vague_orgs = only_vague[only_vague].index
    largest = funding.loc[vague_orgs].sort_values(ascending=False).head(N_LISTED)
    stop_keys = stops.set_index(["uid", middle]).index
    reasons = checks[(checks["answer"] == "partly_general") & checks.set_index(["uid", middle]).index.isin(stop_keys)]
    vague_table = pd.DataFrame({
        "Organization": largest.index.map(work["names"]), in_millions: (largest / 1e6).map("{:,.0f}".format).to_numpy(),
        "stops at": largest.index.map(stops.groupby("uid")[middle].agg(lambda names: "; ".join(sorted(set(names))))),
        "why the checker found it too vague": largest.index.map(reasons.drop_duplicates("uid").set_index("uid")["reason"])})
    from_description = (work["orgs"]["text_status"] == "lines of work from description").sum()

    # the extraction's own label for the same lines
    says_vague = lines.set_index(UNIT_ID)["specificity"].isin(VAGUE_LINE)
    stopped = work["stopped"][work["stopped"][UNIT_ID].isin(lines[UNIT_ID]) & ~work["stopped"]["waiting"]]
    stopped_vague, checker_vague = stopped[UNIT_ID].map(says_vague), stopped["answer"] == "partly_general"
    only_areas = lines["specificity"].isin(VAGUE_LINE).groupby(lines["uid"]).all()
    area_orgs, other_orgs = only_areas[only_areas].index, only_areas[~only_areas].index

    # the list to try better text for
    found = better_text_candidates(work, settings)
    table, candidates = found["table"], found["table"]["uid"]
    Path(out_folder).mkdir(parents=True, exist_ok=True)
    table.to_csv(Path(out_folder) / CANDIDATES_FILE, index=False)
    print(f"Wrote {Path(out_folder) / CANDIDATES_FILE} ({len(table):,} organizations)")
    n_at = table["mapping_stops_at"].value_counts()
    n_middle, n_top, n_none = (n_at.get(name, 0) for name in [f"a {middle}", f"a {top} only", "no match"])
    n_both_lists = candidates.isin(vague_orgs).sum()
    first = table.head(N_LISTED)
    first = pd.DataFrame({
        "Organization": first["Organization"], in_millions: (first["funding_usd"] / 1e6).map("{:,.0f}".format),
        "lines of work": first["lines_of_work"], "mapping stops at": first["mapping_stops_at"],
        "a line of work both call vague": first["uid"].map(found["activity"])})
    waiting_note = (f"; and {found['n_waiting']:,} that would be on it but have a checker call with no answer yet"
                    if found["n_waiting"] else "")

    summary = (
        f"<b>For extraction ({METHOD_OWNER}).</b> {len(vague_orgs):,} organizations "
        f"({percent(len(vague_orgs), n_all)} of all organizations, "
        f"{percent(funding.loc[vague_orgs].sum(), all_funding)} of all funding) stop only because their texts are "
        f"too vague, by the checker's answers; better text may place them (not tested). Separately, {len(table):,} "
        f"organizations reach no {checked} and every line of theirs the checker read is vague to both the extraction "
        f"and the checker: {n_middle:,} stop at a {middle}, {n_top:,} at a {top} only, {n_none:,} match nothing "
        f"({n_both_lists:,} overlap with the {len(vague_orgs):,}).")
    html = [
        f"<p><b>Text too vague.</b> {len(vague_orgs):,} organizations stop at a {middle} only because their texts are "
        f"too vague ({percent(funding.loc[vague_orgs].sum(), all_funding)} of all funding). Separately, "
        f"{from_description:,} organizations ({percent(from_description, n_all)} of all organizations) got their "
        "lines of work from their short description, with no usable website text. The largest of the too-vague ones, "
        "with the checker's reason:</p>",
        html_table(vague_table),
        "<p><b>What the extraction itself says.</b> It labels each line of work as specific (says what the work is), "
        "naming only an area, or with no subject.</p>",
        bullets([
            f"{100 * says_vague.mean():.1f}% of all lines of work name only an area or have no subject.",
            "Among stopped lines of work with every checker answer in: "
            f"{100 * stopped_vague[checker_vague].mean():.1f}% of those the checker calls too vague, and "
            f"{100 * stopped_vague[~checker_vague].mean():.1f}% of the others.",
            f"{len(area_orgs):,} organizations have only such lines "
            f"({percent(funding.loc[area_orgs].sum(), all_funding)} of all funding). "
            f"{100 * area_orgs.isin(work['reaches']).mean():.1f}% of them reach a {checked}, against "
            f"{100 * other_orgs.isin(work['reaches']).mean():.1f}% of organizations with at least one specific line."]),
        f"<p><b>Organizations to try better text for: {len(table):,}</b> "
        f"({percent(table['funding_usd'].sum(), all_funding)} of all funding). They reach no {checked}, and every "
        "line of theirs the checker read is vague to both the extraction and the checker. We count only lines where "
        "both agree, because the extraction alone flags many lines the checker reads as specific enough.</p>",
        bullets([
            f"Where their mapping stops: {n_middle:,} at a {middle}, {n_top:,} at a {top} only, {n_none:,} match "
            "nothing.",
            f"{n_both_lists:,} of them are also among the {len(vague_orgs):,} above whose every stop is too vague.",
            f"Not on the list: {(~area_orgs.isin(found['read'])).sum():,} of the {len(area_orgs):,} organizations "
            f"with only area lines, because the checker read none of their lines (no {checked} scored in its "
            f"band){waiting_note}.",
            f"Better text (another page of the site, or a fuller description) might let them reach a {checked}. "
            "This is not tested."]),
        f"<p>The full list: <a href='{CANDIDATES_FILE}'>{CANDIDATES_FILE}</a> (one row per organization, largest "
        "funding first: where its mapping stops, the text both call vague, and one of the checker's reasons). The "
        "largest:</p>",
        html_table(first)]
    start_with = f"; start with the {len(table):,} vague to both models ({CANDIDATES_FILE})" if len(table) else ""
    rows = [suggestion("strong", METHOD_OWNER, "get richer text", "organizations whose every stop is 'too vague' (re-scrape or "
                       f"extract more detail){start_with}", "texts", len(vague_orgs), organizations=f"{len(vague_orgs):,}",
                       funding=dollars(funding.loc[vague_orgs].sum()))]
    return summary, html, rows


def jev_section(work: dict, settings: MappingSettings) -> tuple[str, list[str], list[dict]]:
    """Texts for which the checker named a better entry than those Jev scored high enough to ask about."""
    top, middle, checked = settings.levels
    better, calls = work["better"], work["calls"]
    n_other_level = (calls["better_id"] != "").sum() - len(better)

    # the ones the mapping doesn't have
    matched = work["paths"].dropna(subset=[checked]).set_index([UNIT_ID, checked]).index
    new = better[~better.set_index([UNIT_ID, "better"]).index.isin(matched)]
    counts = new.groupby("better")[UNIT_ID].nunique().sort_values(ascending=False)
    table = counts.head(TOP_JEV_MISSES).rename_axis(checked).rename("texts").reset_index()

    # what the extraction says about those lines: mostly specific lines point to Jev's question, vague ones to the text
    lines = new.merge(work["lines"][[UNIT_ID, "specificity", "subject"]], on=UNIT_ID)
    specific = lines[lines["specificity"] == "specific"]
    share = (lines["specificity"] == "specific").groupby(lines["better"]).mean()
    subjects = specific.dropna(subset=["subject"])
    subjects = subjects["subject"].map(subject_key).groupby(subjects["better"]).agg(
        lambda names: "; ".join(f"{name} ({n})" for name, n in names.value_counts().head(5).items()))
    table["of them lines of work"] = table[checked].map(lines.groupby("better")[UNIT_ID].nunique()).fillna(0).astype(int)
    table["specific (extraction)"] = table[checked].map(share.map("{:.0%}".format))
    table["most common subjects of the specific lines"] = table[checked].map(subjects)

    most_often = ", ".join(counts.head(3).index)
    summary = (f"<b>For our method ({METHOD_OWNER}).</b> In {len(new):,} texts the checker suggested a better "
               f"{checked} that Jev had scored too low to match, most often {most_often}. Rewording those "
               f"{checked}s' Jev questions could fix this (not tested).")
    other_level = (f"; in {n_other_level:,} more it suggested a {top} or {middle}, not counted here" if n_other_level else "")
    html = [
        f"<p><b>Jev's questions.</b> In {len(new):,} texts the checker suggested a better {checked} that Jev had "
        f"scored too low to match. (It suggested a {checked} in {len(better):,} texts in all, but in "
        f"{len(better) - len(new):,} the mapping had matched it already{other_level}.) Rewording these {checked}s' "
        "questions would mean re-scoring them with Jev; no new labels are needed. Which to reword: where most of the "
        "lines are specific, their subjects show the kind of work the question misses; where most name only an area, "
        "better text is "
        "the likelier fix.</p>", html_table(table)]
    rows = [suggestion("check", METHOD_OWNER, "reword Jev's question", f"{checked}s Jev scores too low ({len(new):,} texts), "
                       f"largest: {most_often}", "Jev", len(new))] if len(new) else []
    return summary, html, rows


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


def suggestions_section(rows: list[dict], unit: str, settings: MappingSettings) -> list[str]:
    """Every suggestion, the strongest first."""
    _, middle, checked = settings.levels
    columns = ["strength", "for", "action", "suggestion", "where", "organizations", "checker named one", "funding"]
    table = pd.DataFrame(rows).assign(rank=lambda t: t["strength"].map(STRENGTHS.index))
    table = table.sort_values(["rank", "n"], ascending=[True, False]).reindex(columns=columns)
    merged = (f"Topics in one {middle} whose subjects mean nearly the same (embeddings at least {MERGE_SIMILARITY:g} "
              "alike) "
              "are merged into one row. " if unit == "topic" else
              "Until the topics are made, subjects are rows as written, so near-synonyms are separate rows. ")
    return [
        "<h2>4. All suggestions</h2>",
        f"<p>Ranked by how many signals agree, then by organizations. <b>Strong</b>: two signals agree (for a new "
        f"{checked}, the extraction's {unit} and the checker naming a missing {checked} for the same work; for "
        "better text, the extraction and the checker both calling it vague). <b>Check</b>: one signal, worth a look. "
        f"<b>Question</b>: a decision for {settings.taxonomy_owner}. {merged}Sections 2 and 3 hold the detail behind "
        "each "
        "row.</p>", html_table(table)]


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
    owner, (low, high) = settings.taxonomy_owner, settings.check_band
    work = load_work(folder, settings)
    record, topics = work["record"], load_topics(folder)
    test = load_test_sample(record["label_runs"]["test"], settings)
    unit = "topic" if topics["topics"] is not None else "subject"
    lines = split_topic_lines(work, topics["topics"], settings)

    stops_summary, stops_html, stops_rows = stops_section(work, test, settings)
    missing_summary, missing_html, missing_rows = missing_section(lines, topics, work, settings)
    narrow_html, narrow_rows = narrow_section(lines, work, unit, page, settings)
    overlap_html, overlap_rows = overlap_section(work, settings)
    vague_summary, vague_html, vague_rows = vague_section(work, out_folder, settings)
    jev_summary, jev_html, jev_rows = jev_section(work, settings)
    checker_row = suggestion("check", METHOD_OWNER, "test a checker", f"for {top}s and {middle}s, on a new test sample",
                             f"{top}s and {middle}s")
    rows = [*missing_rows, *narrow_rows, *overlap_rows, *boundary_rows(work, page, settings), *stops_rows, *vague_rows,
            *jev_rows, checker_row]

    title = f"Report 4: improvement suggestions ({settings.project})"
    html = [
        back_link(page.get("progress_url")),
        f"<h1>{title}</h1>",
        f"<p class='sub'>Based on the mapping of {len(work['orgs']):,} organizations to the {settings.taxonomy_name} "
        f"({record['method']['taxonomy_file']}), run {record['run']}, checked against the labeller's blind answers for "
        f"{len(test['orgs']):,} of them: what could be improved, given where the mapping stands now.</p>",
        unfinished_notice(work, settings), terms_box(work, test, settings),
        "<h2>In brief</h2>", bullets([stops_summary, missing_summary, vague_summary, jev_summary]),
        *stops_html,
        f"<h2>2. For the taxonomy ({owner})</h2>", *missing_html, *narrow_html, *overlap_html,
        f"<h2>3. For extraction and for our method ({METHOD_OWNER})</h2>", *vague_html, *jev_html,
        *suggestions_section(rows, unit, settings),
        "<h2>How these numbers were made</h2>",
        f"<p>No new AI calls. Stops come from the export's matches for every text, as the rule made them (before "
        f"stopped texts are moved down to an entry their organization reached; that move changes no organization's "
        f"matches). Reasons come from the checker's answers on the full run; the checker reads only {checked}s Jev "
        f"scored {low:g} to {high:g}, so it can name a missing {checked} only where Jev scored a neighbouring one in "
        f"that range. {'Topics group' if unit == 'topic' else 'Subjects count'} the extraction's subjects of stopped "
        f"lines of work{' by their text embeddings' if unit == 'topic' else ' as written'}: read the examples before "
        f"trusting a count. {settings.deepest_level_plural} are not covered: this report stops at {checked}s.</p>",
        "<p class='sub' style='margin-top:28px'>Written by <code>improvement_report.py</code> (vdl-tools) from stored "
        "results; no new AI calls.</p>"]
    search = ("Improvement suggestions report for mapping organizations to a taxonomy: where the mapping stops short "
              "of the deepest checked level and why, likely missing entries, definitions too narrow, overlapping "
              "entries, vague text, and a ranked list of suggestions for the taxonomy owner and the method. Charts "
              "and tables.")
    return write_page(html, title, search, out_folder, PAGE_FILE, style=NOTICE_STYLE)
