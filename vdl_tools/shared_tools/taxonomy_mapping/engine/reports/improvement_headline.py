"""
The top of Report 4: what could be improved, at a glance
========================================================

Five large numbers, then two sections for the taxonomy's owner and two for our method, each with one row of bars per
finding, and what to know before acting on them.

Words used in the code: a "stop" is an organization's work that matches a middle entry (a Sub-Pillar) but none of the
checked entries (Solutions) under it. "Specific work" is such work whose text says clearly what it is.
"""

from html import escape

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import middle_95
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import key, percent, stacked_bar, tiles
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.stopped_work import subject_key
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

METHOD_OWNER = "VDL"         # who receives the suggestions about extraction and our method

N_MIDDLE_SHOWN = 8           # middle entries with a bar of their own; the others share one sentence
N_TOPICS_SHOWN = 3           # topics named under each of them
MIN_TO_RANK = 100            # a middle entry with fewer organizations gets a warning
MIN_TESTED = 10              # tested stops a middle entry needs before we warn that it is often wrong itself
N_PAIRS_SHOWN = 6            # overlapping pairs with a bar of their own
N_REASONS_SHOWN = 3          # reasons for stops with a bar of their own; the others share one
N_LOW_SHOWN = 6              # entries shown where Jev scored the better fit too low

BLUE, PALE, GREY = "#2a78d6", "#c9dff7", "#e4e4e1"
WHITE_INK, DARK_INK = "#fff", "#1d2330"

# five large numbers in one row; on a phone the fifth takes a full row
FIVE_TILES_STYLE = ("<style>@media(min-width:761px){.tiles{grid-template-columns:repeat(5,minmax(0,1fr))}}"
                    "@media(max-width:760px){.tiles div:last-child{grid-column:1/-1}}</style>")


def bar_row(name: str, below: str, parts: list[tuple[str, float, str, str, str]]) -> str:
    """One finding: its name and a smaller line on the left, its bar on the right (parts: see stacked_bar)."""
    return f"<div class='row why'><span><b>{name}</b><small>{below}</small></span>{stacked_bar(parts)}</div>"


# ---------------------------------------------------------------------------
# The numbers
# ---------------------------------------------------------------------------

def specific_work_table(work: dict, missing: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """
    For each middle entry, how many of its organizations have work there without a checked entry.

    Parameters:
        work: From improvement_report.load_work.
        missing: The "missing" lines of improvement_report.split_topic_lines.

    Returns:
        One row per middle entry, the largest specific share first: the top and middle entry, orgs (all matched to
        it), specific (with specific work and no checked entry for it), other (the other organizations that stop
        there), and both as shares of orgs in percent.
    """
    top, middle, _ = settings.levels
    entry = [top, middle]
    matched = work["paths"].dropna(subset=[middle])
    specific = missing[[*entry, "uid"]].drop_duplicates()
    # An organization with specific work here may also reach a checked entry here with other work. Then it is not a
    # stop, so the two groups are counted apart instead of subtracted.
    stops = work["stops"][[*entry, "uid"]].merge(specific.assign(is_specific=True), on=[*entry, "uid"], how="left")
    other = stops[stops["is_specific"].isna()]
    table = pd.DataFrame({"orgs": matched.groupby(entry)["uid"].nunique(), "specific": specific.groupby(entry).size(),
                          "other": other.groupby(entry).size()}).fillna(0).astype(int)
    table["specific_share"] = 100 * table["specific"] / table["orgs"]
    table["other_share"] = 100 * table["other"] / table["orgs"]
    return table.sort_values("specific_share", ascending=False, kind="stable").reset_index()


def tested_stops(sample: pd.DataFrame, verdicts: pd.Series, test: dict, n_all: int) -> dict:
    """
    What the test says about stops whose middle entry is itself wrong, with 95% ranges from resampling organizations.

    Parameters:
        sample: The test organizations' stops.
        verdicts: From improvement_report.label_verdicts, one per stop.
        n_all: How many organizations the mapping covers.

    Returns:
        dict with n (tested stops), wrong_share and its range in percent; n_wrong_orgs, wrong_orgs_share in percent,
        and the estimate for all organizations with its range, rounded to hundreds.
    """
    is_wrong = verdicts == "wrong"
    n_stops = sample.groupby("uid").size().reindex(test["orgs"], fill_value=0).to_numpy()
    n_wrong = is_wrong.groupby(sample["uid"]).sum().reindex(test["orgs"], fill_value=0).to_numpy()
    has_wrong, draws = n_wrong > 0, test["draws"]
    with np.errstate(invalid="ignore", divide="ignore"):           # a resample can hold no stop at all
        share_lo, share_hi = middle_95(100 * n_wrong[draws].sum(axis=1) / n_stops[draws].sum(axis=1))
    orgs_lo, orgs_hi = middle_95(has_wrong[draws].mean(axis=1))
    return {"n": len(sample), "wrong_share": 100 * is_wrong.mean(), "wrong_lo": share_lo, "wrong_hi": share_hi,
            "n_wrong_orgs": int(has_wrong.sum()), "wrong_orgs_share": 100 * has_wrong.mean(),
            "estimate": round(has_wrong.mean() * n_all, -2), "estimate_lo": round(orgs_lo * n_all, -2),
            "estimate_hi": round(orgs_hi * n_all, -2)}


def scored_too_low(work: dict, settings: MappingSettings) -> pd.DataFrame:
    """Texts for which the checker named a better entry that the mapping doesn't have, because Jev scored it too low:
    activity_id, uid, better, kind ("specific" or "vague" for a line of work, "description") and subject."""
    checked = settings.checked_level
    better = work["better"]
    matched = work["paths"].dropna(subset=[checked]).set_index([UNIT_ID, checked]).index
    new = better[~better.set_index([UNIT_ID, "better"]).index.isin(matched)]
    new = new.merge(work["units"][[UNIT_ID, "uid", "unit_kind", "specificity", "subject"]], on=UNIT_ID)
    kind = np.where(new["specificity"] == "specific", "specific", "vague")
    return new.assign(kind=np.where(new["unit_kind"] == "line of work", kind, "description"))


# ---------------------------------------------------------------------------
# Large numbers
# ---------------------------------------------------------------------------

def improvement_tiles(work: dict, missing: pd.DataFrame, n_pairs: int, n_better_text: int, tested: dict, n_test: int,
                      low: pd.DataFrame, settings: MappingSettings) -> str:
    """The five large numbers, each with who can act on it."""
    _, middle, checked = settings.levels
    owner, n_all = settings.taxonomy_owner, len(work["orgs"])
    n_specific, n_low = missing["uid"].nunique(), low["uid"].nunique()
    n_without = n_all - len(work["reaches"])
    n_low_texts, n_texts = low[UNIT_ID].nunique(), work["units"][UNIT_ID].nunique()
    return tiles([
        (f"{n_specific:,}", f"organizations ({percent(100 * n_specific / n_all)}) have specific work that fits a "
         f"{middle} but no {checked}", f"For {owner} to check"),
        (f"{n_pairs:,}", f"pairs of {checked}s overlap by half or more", f"For {owner}: say how they differ"),
        (f"{n_better_text:,}", f"organizations ({percent(100 * n_better_text / n_all)}) match no {checked} and have "
         "text that looks too vague", f"For {METHOD_OWNER}: find better text. They are "
         f"{percent(100 * n_better_text / max(n_without, 1))} of the {n_without:,} organizations with no {checked}"),
        (f"~{tested['estimate']:,.0f}", f"organizations ({percent(tested['wrong_orgs_share'])}) have some work under "
         f"the wrong {middle}", f"For {METHOD_OWNER}: an estimate, from {tested['n_wrong_orgs']} of the {n_test} "
         "organizations we tested"),
        (f"{n_low:,}", f"organizations ({percent(100 * n_low / n_all)}) have text that may fit a {checked} Jev scored "
         f"too low", f"For {METHOD_OWNER}: reword Jev's questions. {n_low_texts:,} texts, "
         f"{percent(100 * n_low_texts / n_texts)} of all")])


# ---------------------------------------------------------------------------
# For the taxonomy's owner
# ---------------------------------------------------------------------------

def why_no_entry(verdicts: pd.Series, n_specific: int, n_test: int, settings: MappingSettings) -> str:
    """The labeller's reasons for the tested stops with specific work, the most common first."""
    _, middle, checked = settings.levels
    if verdicts.empty:
        return f"<p>None of our {n_test} test organizations shows why this work got no {checked}.</p>"
    reasons = {"missed": f"an existing {checked} fits, but the mapping missed it",
               "partly_general": "the text was too vague to choose one",
               "partly_specific": f"a {checked} is close, but its definition is too narrow",
               "wrong": f"the {middle} was wrong", "partly_adjacent": "the work was only related"}
    counts = verdicts.value_counts()
    found = counts.reindex(list(reasons), fill_value=0).sort_values(ascending=False, kind="stable")
    sentences = " ".join(f"In {n}, {reasons[reason]}." for reason, n in found.items() if n)
    n_gaps = counts.get("no", 0)
    gaps = f"In {n_gaps}, a {checked} was truly missing." if n_gaps else f"In none was a {checked} truly missing."
    return (f"<p><b>Why did this work get no {checked}?</b> Our {n_test} test organizations have {n_specific} dark blue "
            f"cases. In {len(verdicts)} of them, no other work of the organization reached a {checked} in that {middle} "
            f"either, and a stronger AI model gave the reason. {sentences} {gaps} So before adding a {checked}, check "
            "whether an existing one fits or could be widened.</p>")


def specific_work_section(table: pd.DataFrame, topics: pd.DataFrame, sample: pd.DataFrame, verdicts: pd.Series,
                          missing: pd.DataFrame, test: dict, settings: MappingSettings) -> list[str]:
    """
    Middle entries by the share of their own organizations with specific work and no checked entry.

    Parameters:
        table: From specific_work_table.
        topics: From improvement_report.count_topics.
        sample, verdicts: The test organizations' stops, and the labeller's view of each.
        missing: The lines of work that ``table`` counts as specific.
    """
    top, middle, checked = settings.levels
    owner = settings.taxonomy_owner
    shown = table[table["specific"] > 0].head(N_MIDDLE_SHOWN)
    rest = table.drop(shown.index)
    longest = (table["specific_share"] + table["other_share"]).max()

    # tested stops per middle entry, and how many of them are under a wrong one
    tested = (verdicts == "wrong").groupby(sample[middle]).agg(["size", "sum"])
    rows = []
    for _, entry in shown.iterrows():
        name = entry[middle]
        largest = topics[topics[middle] == name].sort_values(["named", "organizations", "subject_key"], ascending=[False, False, True])
        listed = [f"{escape(topic[:1].upper() + topic[1:])} ({named} of {n})" for topic, named, n in
                  largest.head(N_TOPICS_SHOWN)[["subject_key", "named", "organizations"]].itertuples(index=False)]
        below = f"{escape(entry[top])}, {entry['orgs']:,} organizations. {'; '.join(listed)}"
        if entry["orgs"] < MIN_TO_RANK:
            below += ". <b>Too few organizations to rank reliably</b>"
        n_tested, n_wrong = tested.loc[name] if name in tested.index else (0, 0)
        if n_tested >= MIN_TESTED and n_wrong >= n_tested / 2:
            below += f". <b>Read with care:</b> this {middle} itself was wrong in {n_wrong} of {n_tested} tested cases"
        parts = [(f"{entry['specific']:,} organizations have specific work with no {checked}", entry["specific_share"], BLUE, WHITE_INK),
                 (f"{entry['other']:,} organizations: no {checked} for other reasons", entry["other_share"], PALE, DARK_INK)]
        rows.append(bar_row(escape(name), below, [
            (tip, 100 * share / longest, percent(share) if share / longest > 0.05 else "", color, ink)
            for tip, share, color, ink in parts]))

    pair = [top, middle, "uid"]
    dark = pd.MultiIndex.from_frame(missing[pair].drop_duplicates())
    n_dark_tested = int(dark.get_level_values("uid").isin(test["orgs"]).sum())
    dark_verdicts = verdicts[pd.MultiIndex.from_frame(sample[pair]).isin(dark)]
    others = "; ".join(f"{escape(name)} ({percent(share)})" for name, share in zip(rest[middle], rest["specific_share"]))
    return [
        f"<h2>For {owner}: specific work with no {checked}</h2>",
        f"<p>Each bar counts a {middle}'s own organizations, so small {middle}s get the same chance as large ones. Dark "
        f"blue is the part to look at: specific work that matches the {middle} but none of its {checked}s. It does not "
        f"mean {owner} needs a new {checked} for all of it.</p>",
        why_no_entry(dark_verdicts, n_dark_tested, len(test["orgs"]), settings),
        key([(f"Specific work with no {checked}", BLUE, ""),
             (f"No {checked} for any of the work there, for other reasons, mostly vague text", PALE, ""),
             (f"(17 of 19): of 19 organizations with this work, a second AI model (the checker) named a missing {checked} "
              "for 17", "", "")]),
        *rows, f"<p>The other {middle}s, by dark blue share: {others}.</p>" if others else ""]


def overlap_overview(pairs: pd.DataFrame, share_several: float, settings: MappingSettings) -> list[str]:
    """
    The pairs of checked entries that overlap by half or more.

    Parameters:
        pairs: The nested pairs from improvement_report.overlapping_pairs.
        share_several: The percentage of matched texts that match more than one checked entry.
    """
    _, middle, checked = settings.levels
    owner = settings.taxonomy_owner
    html = [f"<h2>For {owner}: {checked}s that overlap</h2>"]
    intro = f"<p>A text can match more than one {checked}, and {percent(share_several)} of matched texts do. That is not a mistake. "
    if pairs.empty:
        return [*html, intro + f"No {checked} shares half or more of its texts with a larger one.</p>"]
    shown, rest = pairs.head(N_PAIRS_SHOWN), pairs.iloc[N_PAIRS_SHOWN:]
    rows = []
    for small, large, shared, n_small, inside, where in shown[
            ["smaller", "larger", "shared", "n_small", "inside", "where"]].itertuples(index=False):
        small, large, share = escape(small), escape(large), 100 * inside
        rows.append(bar_row(
            f"{small} and {large}", f"{shared} of the {n_small} texts that match {small} also match {large}. {where[:1].upper() + where[1:]}",
            [(f"{share:.0f}% also match {large}", share, percent(share), BLUE, WHITE_INK),
             (f"{100 - share:.0f}% do not match {large}", 100 - share, "", GREY, DARK_INK)]))
    others = "; ".join(f"{escape(small)} and {escape(large)} ({percent(100 * inside)})" for small, large, inside in
                       zip(rest["smaller"], rest["larger"], rest["inside"]))
    count = "one pair" if len(pairs) == 1 else f"{len(pairs)} pairs"
    return [
        *html, intro + f"But in {count}, at least half of what matches the smaller {checked} also matches the larger "
        f"one. There, {owner} could say how the two differ, or make one part of the other."
        + (f" The {len(shown)} that overlap most:</p>" if len(rest) else "</p>"),
        key([(f"Texts of the smaller {checked} that also match the larger one", BLUE, ""), ("Texts that don't", GREY, "")]),
        *rows, f"<p>The others: {others}.</p>" if others else ""]


# ---------------------------------------------------------------------------
# For our method
# ---------------------------------------------------------------------------

def reasons_section(sample: pd.DataFrame, verdicts: pd.Series, n_test: int, settings: MappingSettings) -> list[str]:
    """Why the tested stops got no checked entry, by the labeller, each with its fix."""
    top, middle, checked = settings.levels
    n_called_vague = ((verdicts == "missed") & (sample["answer"] == "partly_general")).sum()
    reasons = {
        "wrong": (f"The {middle} itself is wrong", f"Fix: test a checker for {top}s and {middle}s; today only {checked}s are checked"),
        "partly_general": (f"The text is too vague to pick a {checked}", "Fix: get more specific text"),
        "missed": (f"A {checked} fits, but the mapping missed it", "Fix: set one rule on how specific is enough; in "
                   f"{n_called_vague} of these the checker called the text too vague"),
        "partly_specific": (f"A {checked}'s definition is too narrow", "Fix: widen the definition"),
        "no": (f"No {checked} fits, a real gap", f"Fix: {settings.taxonomy_owner} adds one"),
        "partly_adjacent": (f"Related work, not what a {checked} is for", "No fix needed")}
    html = [f"<h2>For {METHOD_OWNER}: why some work matches a {middle} but no {checked}</h2>"]
    if verdicts.empty:
        return [*html, f"<p>None of the {n_test} test organizations has such work.</p>"]
    counts = verdicts.value_counts().reindex(list(reasons), fill_value=0).sort_values(ascending=False, kind="stable")
    counts = counts[counts > 0]
    # one leftover reason needs no "everything else"
    n_shown = N_REASONS_SHOWN if len(counts) > N_REASONS_SHOWN + 1 else len(counts)
    rows = [(*reasons[reason], n) for reason, n in counts.iloc[:n_shown].items()]
    rest = counts.iloc[n_shown:]
    if len(rest):
        rows.append(("Everything else", "; ".join(f"{reasons[reason][0]} ({n})" for reason, n in rest.items()), rest.sum()))
    longest = max(n for *_, n in rows)
    return [
        *html, f"<p>We tested the {len(verdicts)} cases found among the {n_test} test organizations. A stronger AI model (the "
        "labeller) read each one and gave its reason.</p>",
        *[bar_row(name, below, [(f"{n} of {len(verdicts)} cases", 100 * n / longest,
                                 f"{n} ({percent(100 * n / len(verdicts))})", BLUE, WHITE_INK)]) for name, below, n in rows]]


def low_scores_section(low: pd.DataFrame, settings: MappingSettings) -> list[str]:
    """The checked entries Jev most often scored too low, by the kind of text."""
    checked = settings.checked_level
    html = [f"<h2>For {METHOD_OWNER}: {checked}s that Jev scores too low</h2>"]
    intro = f"<p>Jev is the fast model that scores every text against every {checked}. "
    if low.empty:
        return [*html, intro + f"The checker named no better {checked} that Jev had scored too low.</p>"]
    counts = pd.crosstab(low["better"], low["kind"]).reindex(columns=["specific", "vague", "description"], fill_value=0)
    counts = counts.loc[counts.sum(axis=1).sort_values(ascending=False, kind="stable").index]
    shown = counts.head(N_LOW_SHOWN)
    longest = shown.sum(axis=1).max()
    # the subjects of the specific lines show the work that Jev's question misses
    specific = low[(low["kind"] == "specific") & low["subject"].notna()]
    often = specific["subject"].map(subject_key).groupby(specific["better"]).agg(
        lambda subjects: ", ".join(subjects.value_counts().index[:3]))
    looks = {"specific": ("specific lines of work", BLUE, WHITE_INK), "vague": ("vague lines of work", PALE, DARK_INK),
             "description": ("descriptions", GREY, DARK_INK)}
    rows = []
    for name, by_kind in shown.iterrows():
        parts = [(f"{n:,} {looks[kind][0]}", 100 * n / longest, f"{n:,}" if n / longest > 0.05 else "", *looks[kind][1:])
                 for kind, n in by_kind.items()]
        rows.append(bar_row(escape(name), f"Often: {escape(often[name])}" if name in often.index else "", parts))
    return [
        *html, intro + f"In {low[UNIT_ID].nunique():,} texts, from {low['uid'].nunique():,} organizations, the checker named "
        f"a better {checked} that Jev had scored too low to match."
        + (f" The {len(shown)} with the most texts:</p>" if len(counts) > len(shown) else "</p>"),
        key([("Specific lines of work: reword Jev's question", BLUE, ""), ("Vague lines of work: find better text", PALE, ""),
             ("Descriptions", GREY, "")]), *rows]


# ---------------------------------------------------------------------------
# Before acting
# ---------------------------------------------------------------------------

def cautions(sample: pd.DataFrame, verdicts: pd.Series, tested: dict, n_better_text: int, has_topics: bool,
             settings: MappingSettings) -> list[str]:
    """What to know before acting on the page's suggestions."""
    _, middle, checked = settings.levels
    called_vague = sample["answer"] == "partly_general"
    n_agree = (called_vague & (verdicts == "partly_general")).sum()
    notes = []
    if called_vague.any():
        notes.append(f"\"Too vague\" is the checker's view. The labeller agreed in {n_agree} of the {called_vague.sum()} tested "
                     f"cases that the checker called too vague, so better text may help fewer than {n_better_text:,} "
                     "organizations.")
    grouped = "The topics are grouped and named by AI models, so read" if has_topics else "Read"
    notes.append(f"None of the fixes has been tested. {grouped} the examples before adding a {checked}.")
    if tested["n"]:
        notes.append(
            f"We tested only {tested['n']} cases, so the shares are rough. For example, the {percent(tested['wrong_share'])} "
            f"under the wrong {middle} could really be anywhere from {percent(tested['wrong_lo'])} to "
            f"{percent(tested['wrong_hi'])}, and the {tested['estimate']:,.0f} organizations anywhere from "
            f"{tested['estimate_lo']:,.0f} to {tested['estimate_hi']:,.0f}. Both count only work that matches a {middle} "
            f"but no {checked} under it.")
    return ["<h2>Before you act on these</h2>", *[f"<p>{note}</p>" for note in notes]]
