"""
Why a mapping's mistakes happen
===============================

Each wrong or missed match at the checked level goes into a group, by the answer a model gave about it: the
labeller's for a wrong match, the checker's for a missed one, or Jev's score if the checker never saw it. Each
group points to a different fix.

Moved from oneearth/jev/solutions (error_groups.py, and the mistakes section of quality_report.py).
"""

import altair as alt
import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import to_orgs
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import bullets, html_table, svg
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

# The labeller's and checker's answers in plain words, closest to yes first
ANSWER_NAMES = {"yes": "yes", "partly_specific": "partly specific", "partly_adjacent": "partly adjacent",
                "partly_general": "partly general", "no": "no"}
ANSWER_COLORS = {"yes": "#2f7d4f", "partly_specific": "#7b3294", "partly_adjacent": "#8fb3d9",
                 "partly_general": "#e0a040", "no": "#c9ced6"}

STEP_COLORS = ["#eb6834", "#f3a988", "#2a78d6", "#9dbbe0", "#b0b0b0"]
NO_ANSWER_STEP = "missed match, the checker's call failed"


def mistake_steps(settings: MappingSettings) -> list[str]:
    """The step each mistake comes from: two for wrong matches, then two for missed ones."""
    low, high = settings.check_band
    return [f"wrong match, let in by Jev's score ({high:g} or more)", "wrong match, let in by the checker",
            "missed match, turned down by the checker", f"missed match, Jev scored it below {low:g}"]


def mistake_groups(settings: MappingSettings) -> pd.DataFrame:
    """Every group of mistakes: its answer code (the index), bar label, meaning, how we know and what would fix it,
    then its name and fix in a few words for the top of the page."""
    checked, low = settings.checked_level, settings.check_band[0]
    groups = [
        ("partly_general", "Partly general: the text names only a wider area",
         f"The text names only a wider area (say, 'clean energy'), not the work this {checked} requires. The labeller "
         "and the mapping disagreed on whether that is enough.",
         "partly_general, missing = text",
         "Richer lines of work from extraction, or one clearer rule, shared by both models, on how specific a text "
         "must be.",
         "The text names only a wider area, such as 'clean energy'",
         "extract more specific text, or set one rule on how specific is enough"),
        ("partly_adjacent", f"Partly adjacent: related work, not this {checked}'s purpose",
         f"The work sits next to this {checked}'s subject but isn't what the {checked} is for. One side counted it, "
         "the other didn't.",
         "partly_adjacent, missing = nothing", f"Say in the {checked}'s definition what is in and what is out.",
         f"Related work, but not what the {checked} is for", "say in the definition what is in and what is out"),
        ("low score", "Jev's score too low for the checker to see",
         f"Jev scored the right {checked} below {low:g}, so the checker never read it.",
         "Jev's score (no LLM answer)", f"Reword Jev's question for that {checked}, or lower the floor (more checker calls).",
         "Jev scored it too low, so the checker never saw it", "reword Jev's question, or lower the cutoff"),
        ("partly_specific", f"Partly specific: the {checked}'s definition is too narrow",
         f"The work is this {checked}'s own purpose, but its definition leaves it out, and no other {checked} covers "
         "it.",
         "partly_specific, missing = definition", f"Widen the {checked}'s definition.",
         "The definition is too narrow", "widen the definition"),
        ("no", "No: a plain disagreement",
         f"One side says the work doesn't fit this {checked} at all; the other says it does. Not a gap in the text or "
         "the taxonomy.",
         "no (or, for a wrong match, never on Jev's list for the labeller)",
         "No taxonomy change; read these by hand to see which side is wrong.",
         "The two models plainly disagree", "read these by hand"),
        ("no answer", "No answer from the checker (the call failed)",
         f"The {checked} was in the checker's band, but its call has no answer yet, so it counts as not matched.",
         "answered = False in the checker's answers", "Finish the checker's full run (the calls that failed).",
         "The checker's call failed", "finish the checker's run"),
    ]
    return pd.DataFrame(groups, columns=["answer", "bar in the chart", "what it means", "how we know",
                                         "what would fix it", "in short", "fix in short"]).set_index("answer")


# ---------------------------------------------------------------------------
# Finding the mistakes
# ---------------------------------------------------------------------------

def find_mistakes(test: dict, settings: MappingSettings) -> pd.DataFrame:
    """
    Every wrong or missed match of the test sample at the checked level.

    Returns:
        DataFrame with one row per (organization, entry): row and column (its place in the matrix), kind ("wrong"
        or "missed"), group (a key of mistake_groups) and step.
    """
    low, high = settings.check_band
    by_score, by_checker, turned_down, too_low = mistake_steps(settings)
    S, units, node_ids = test["S"], test["units"], test["nodes"]["node_id"].to_numpy()
    checked = np.zeros(S.shape[1], dtype=bool)
    checked[test["columns"][settings.checked_level]] = True

    # the labeller's best answer on each (organization, entry), and the checker's on each (text, entry)
    closeness = {answer: rank for rank, answer in enumerate(ANSWER_NAMES)}
    labels = test["labels"].assign(rank=lambda t: t["answer"].map(closeness)).sort_values("rank")
    best_answer = labels.drop_duplicates(["uid", "node_id"]).set_index(["uid", "node_id"])["answer"].to_dict()
    checks = test["checks"].set_index([UNIT_ID, "node_id"])
    checker_answer, answered = checks["answer"].to_dict(), checks["answered"].to_dict()

    rows = []
    # wrong: matched, but the labeller doesn't say yes
    high_score = to_orgs(S >= high, test)
    for row, column in zip(*np.where(test["matched"] & ~test["labelled"] & checked)):
        group = best_answer.get((test["orgs"][row], node_ids[column]), "no")      # never on its list: a no
        rows.append({"row": row, "column": column, "kind": "wrong", "group": group,
                     "step": by_score if high_score[row, column] else by_checker})
    # missed: the labeller says yes, but it isn't matched. The text Jev scored highest tells why
    text_rows = units.groupby("uid").indices
    for row, column in zip(*np.where(~test["matched"] & test["labelled"] & checked)):
        mine = text_rows[test["orgs"][row]]
        yes_rows = mine[test["labelled_texts"][mine, column]]
        best = yes_rows[np.argmax(S[yes_rows, column])]
        pair = (units[UNIT_ID].iloc[best], node_ids[column])
        if S[best, column] < low:
            group, step = "low score", too_low
        elif not answered.get(pair, True):
            group, step = "no answer", NO_ANSWER_STEP
        else:
            group, step = checker_answer.get(pair, "no"), turned_down
        rows.append({"row": row, "column": column, "kind": "missed", "group": group, "step": step})
    return pd.DataFrame(rows, columns=["row", "column", "kind", "group", "step"])


# ---------------------------------------------------------------------------
# The page section
# ---------------------------------------------------------------------------

def mistakes_chart(mistakes: pd.DataFrame, bars: list[str], steps: list[str], checked: str) -> alt.Chart:
    """Wrong and missed matches, by reason (bar, largest first) and by the step involved (color)."""
    sizes = mistakes.groupby("bar").size()
    table = mistakes.groupby(["bar", "step"]).size().rename("n").reset_index()
    table = table.assign(label=lambda t: t["bar"] + " (" + t["bar"].map(sizes).astype(str) + ")",
                         rank=lambda t: t["step"].map(steps.index),
                         tip=lambda t: t["bar"] + ": " + t["n"].astype(str) + " " + t["step"])
    return alt.Chart(table).mark_bar().encode(
        y=alt.Y("label:N", title=None, sort=[f"{bar} ({sizes.get(bar, 0)})" for bar in bars],
                axis=alt.Axis(labelLimit=420, labelFontSize=12)),
        x=alt.X("n:Q", title=f"organization–{checked} pairs", stack=True),
        color=alt.Color("step:N", sort=steps, title=None, scale=alt.Scale(domain=steps, range=STEP_COLORS),
                        legend=alt.Legend(orient="bottom", columns=2, labelLimit=320)),
        order=alt.Order("rank:Q"), description="tip:N",
    ).properties(width=360, height=34 * len(bars))


def mistakes_section(mistakes: pd.DataFrame, sample: str, labeller: str, checker: str,
                     settings: MappingSettings) -> list[str]:
    """Who answers, what each answer means, the key, the chart, and one sentence on the largest groups."""
    checked = settings.checked_level
    key = mistake_groups(settings)
    steps = mistake_steps(settings)
    if (mistakes["group"] == "no answer").any():
        steps.append(NO_ANSWER_STEP)
    else:
        key = key.drop("no answer")
    # largest group first
    sizes = mistakes.groupby("group").size().reindex(key.index).fillna(0).astype(int).sort_values(ascending=False)
    key = key.loc[sizes.index]
    bar_names = key["bar in the chart"]
    mistakes = mistakes.assign(bar=mistakes["group"].map(bar_names))
    n_wrong = int((mistakes["kind"] == "wrong").sum())

    def describe(group):
        wrong = int(((mistakes["group"] == group) & (mistakes["kind"] == "wrong")).sum())
        return f"'{bar_names[group]}' ({sizes[group]}: {wrong} wrong, {sizes[group] - wrong} missed)"
    found = sizes[sizes > 0].index
    causes = (f"The largest group is {describe(found[0])}"
              + (f"; next come {' and '.join(describe(g) for g in found[1:3])}" if len(found) > 1 else "")
              + f". {sizes['partly_specific']} point to a definition that is too narrow.")
    return [
        f"<p>The {sample} has {n_wrong} wrong and {len(mistakes) - n_wrong} missed {checked} matches, each one an "
        f"organization and a {checked}. Two AI models answer about each match, with the same answer rules: the "
        f"<b>labeller</b> ({labeller}; its answers are our reference) and the <b>checker</b> ({checker}; part of the "
        "mapping, it reads the borderline matches). Besides yes or no, each can answer one of three kinds of "
        "'partly', and says what is missing for a yes (<code>missing</code>: <code>text</code>, "
        "<code>definition</code> or <code>nothing</code>):</p>",
        bullets([
            f"<b>partly general</b> (missing = text): the text names only a wider area, not the work the {checked} "
            "requires.",
            f"<b>partly specific</b> (missing = definition): the work is this {checked}'s own purpose, but its "
            f"definition leaves it out, and no other {checked} covers it.",
            f"<b>partly adjacent</b> (missing = nothing): the work sits next to this {checked}'s subject but is not "
            f"its purpose. Both models may say yes to several {checked}s, so this doesn't mean another fits better."]),
        "<p>A <b>wrong match</b> is one the mapping made and the labeller did not say yes to; we read why from the "
        "labeller's answer. A <b>missed match</b> is one the labeller said yes to and the mapping didn't make; we "
        f"read why from the checker's answer on that text, or, when Jev scored it below {settings.check_band[0]:g}, "
        "from Jev's score. Each bar below is one of these reasons, largest first.</p>",
        html_table(key.drop(columns=["in short", "fix in short"])),
        svg(mistakes_chart(mistakes, bar_names.tolist(), steps, checked)),
        f"<p>{causes}</p>"]
