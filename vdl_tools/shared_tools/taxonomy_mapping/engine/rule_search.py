"""
Can another rule on Jev's scores do better, without a checker?
==============================================================

``search`` tries about 25,000 rules on a labelled sample. Each turns Jev's stored scores into matches, so trying one is
free. ``held_out`` then gives the honest answer: it picks the best rule of each family on half the organizations and
measures it on the other half, many times.

The families, each compared with the plain cutoff rule in the settings:

- **tiers per level**: main, fallback and child cutoffs that differ by level;
- **one cutoff** for every level;
- **a cutoff per level**;
- **best child**: a cutoff per level, plus the best-scoring child of each matched middle entry;
- **several hints**: a cutoff per level, plus an entry that two or more of an organization's texts score fairly high.

An organization matches an entry if any of its texts does. No paid calls.
"""

import itertools
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import (
    add_parents,
    plain_cutoff_rule,
    score_matrix,
    tiered_rule,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import (
    SEED,
    add_labels,
    add_organizations,
    org_counts,
    precision_recall,
    to_orgs,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

PLAIN = "plain cutoff rule"
OFF = 2.0                                    # a cutoff that no score reaches
N_SPLITS = 10                                # random splits into two halves; each half is used both ways

# What to pick a rule for: the best balance of precision and recall (F1), or the most recall at a precision floor
GOALS = {"best F1": None, **{f"most recall at {floor}% precision": floor for floor in (80, 85, 90, 95)}}

# The agreed bar for a change, in points at the level it is about: one measure up by at least 3 with the other down by
# at most 1, or both up by at least 4 together. No other level, and not the share of organizations matched, may lose
# more than 2.
BAR_GAIN, BAR_LOSS, BAR_BOTH, BAR_ELSEWHERE = 3, 1, 4, 2


def load_labelled_sample(folders: list[Path], nodes: pd.DataFrame, settings: MappingSettings) -> dict:
    """The labelled texts of one or more folders written by labeller.py, as matrices (measures.add_labels)."""
    def read(name):
        return pd.concat([pd.read_parquet(Path(folder) / f"{name}.parquet") for folder in folders], ignore_index=True)

    d = add_organizations(score_matrix(nodes, read("units"), read("jev_scores"), settings))
    return add_labels(d, read("activity_labels"))


# ---------------------------------------------------------------------------
# The rules: each returns the matched entries of each organization
# ---------------------------------------------------------------------------

def cutoffs_only(d: dict, settings: MappingSettings, cutoffs: tuple) -> np.ndarray:
    """Matches per text with one cutoff per level, and nothing else."""
    off = (OFF,) * len(settings.levels)
    return tiered_rule(d, cutoffs, off, off, settings)


def tiers_per_level(d, settings, main_top, main_middle, main_checked, fallback_above, fallback_checked,
                    child_middle, child_checked):
    """The tiered rule. The two levels above the checked one share a fallback cutoff."""
    return to_orgs(tiered_rule(d, (main_top, main_middle, main_checked),
                               (fallback_above, fallback_above, fallback_checked),
                               (OFF, child_middle, child_checked), settings), d)


def one_cutoff(d, settings, cutoff):
    """The same cutoff at every level."""
    return to_orgs(cutoffs_only(d, settings, (cutoff,) * len(settings.levels)), d)


def cutoff_per_level(d, settings, *cutoffs):
    """A cutoff per level, top to bottom."""
    return to_orgs(cutoffs_only(d, settings, cutoffs), d)


def best_child(d, settings, top, middle, checked, child_cutoff):
    """A cutoff per level, plus the best-scoring child of each matched middle entry from ``child_cutoff`` up."""
    matched = cutoffs_only(d, settings, (top, middle, checked))
    texts = np.arange(len(matched))
    for entry in d["columns"][settings.levels[-2]]:
        children = np.where(d["parent"] == entry)[0]
        if len(children):
            best = children[d["S"][:, children].argmax(axis=1)]
            take = matched[:, entry] & (d["S"][texts, best] >= child_cutoff)
            matched[texts[take], best[take]] = True
    return to_orgs(matched, d)


def several_hints(d, settings, top, middle, checked, hint_cutoff):
    """A cutoff per level, plus a checked-level entry that two or more of the texts score ``hint_cutoff`` or higher."""
    matched = to_orgs(cutoffs_only(d, settings, (top, middle, checked)), d)
    n_hints = np.add.reduceat((d["S"] >= hint_cutoff).astype(int), d["starts"], axis=0)
    columns = d["columns"][settings.checked_level]
    matched[:, columns] |= n_hints[:, columns] >= 2
    return add_parents(matched, d, settings)


def lower_last(*choices) -> list[tuple]:
    """Every combination in which the last cutoff is below the one before it."""
    return [cutoffs for cutoffs in itertools.product(*choices) if cutoffs[-1] < cutoffs[-2]]


# each family: its rule and the cutoffs to try, in the order of the rule's arguments
FAMILIES = {
    PLAIN: (lambda d, settings: to_orgs(plain_cutoff_rule(d, settings), d), [()]),
    "tiers per level": (tiers_per_level, list(itertools.product(
        (0.6, 0.7, 0.8), (0.6, 0.7, 0.8), (0.5, 0.6, 0.7, 0.8, 0.9), (OFF, 0.4, 0.5, 0.6), (OFF, 0.4, 0.5, 0.6, 0.7),
        (OFF, 0.5, 0.6, 0.7), (OFF, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8)))),
    "one cutoff": (one_cutoff, [(round(0.05 * i, 2),) for i in range(4, 19)]),
    "a cutoff per level": (cutoff_per_level, list(itertools.product(
        (0.4, 0.5, 0.6, 0.7), (0.3, 0.4, 0.5, 0.6, 0.7), (0.25, 0.3, 0.35, 0.4, 0.45, 0.5, 0.55, 0.6, 0.7)))),
    "best child": (best_child, lower_last((0.5, 0.6, 0.7), (0.4, 0.5, 0.6), (0.4, 0.5, 0.6), (0.15, 0.2, 0.25, 0.3))),
    "several hints": (several_hints,
                      lower_last((0.5, 0.6, 0.7), (0.4, 0.5, 0.6), (0.4, 0.5, 0.6), (0.2, 0.25, 0.3, 0.35, 0.4))),
}


# ---------------------------------------------------------------------------
# Measures
# ---------------------------------------------------------------------------

def match_counts(matched: np.ndarray, sample: dict) -> np.ndarray:
    """Per organization: at each level the entries matched, matched and right, and right; then whether it has a match."""
    by_level = [org_counts(matched, sample["labelled"], columns) for columns in sample["columns"].values()]
    return np.column_stack([*by_level, matched.any(axis=1)])


def summary(counts: np.ndarray, n_orgs: float, settings: MappingSettings) -> pd.DataFrame:
    """
    Precision and recall at each level, F1 at the checked level, and the organizations matched, all in percent.

    ``counts`` holds ``match_counts`` added up over ``n_orgs`` organizations: one row per rule. No value counts as 0.
    """
    out = {}
    for i, level in enumerate(settings.levels):
        rates = np.nan_to_num(precision_recall(counts[:, 3 * i: 3 * i + 3]))
        out[f"{level} precision"], out[f"{level} recall"] = rates[:, 0], rates[:, 1]
    with np.errstate(invalid="ignore", divide="ignore"):
        out["F1"] = np.nan_to_num(2 * rates[:, 0] * rates[:, 1] / (rates[:, 0] + rates[:, 1]))
    out["organizations matched"] = 100 * counts[:, -1] / n_orgs
    return pd.DataFrame(out)


def reaches_bar(precision, recall):
    """Whether a change in precision and recall, in points, is large enough for the bar. Numbers, or a column of each."""
    one_up = ((precision >= BAR_GAIN) & (recall >= -BAR_LOSS)) | ((recall >= BAR_GAIN) & (precision >= -BAR_LOSS))
    both_up = (precision > 0) & (recall > 0) & (precision + recall >= BAR_BOTH)
    return one_up | both_up


def meets_bar(change: pd.Series, settings: MappingSettings, level: str | None = None) -> bool:
    """
    Whether a change at ``level`` (None: the checked level) meets the agreed bar: large enough there, and no other level loses
    too much. ``change`` is in points, with ``summary``'s columns.
    """
    level = level or settings.checked_level
    better = reaches_bar(change[f"{level} precision"], change[f"{level} recall"])
    elsewhere = [f"{other} {measure}" for other in settings.levels if other != level for measure in ("precision", "recall")]
    return bool(better and change[[*elsewhere, "organizations matched"]].min() >= -BAR_ELSEWHERE)


def random_halves(n_orgs: int) -> np.ndarray:
    """Random halves of the organizations (True: in the half). The second N_SPLITS are the other sides of the first."""
    rng = np.random.default_rng(SEED)
    halves = np.zeros((N_SPLITS, n_orgs), dtype=bool)
    for half in halves:
        half[rng.permutation(n_orgs)[: n_orgs // 2]] = True
    return np.vstack([halves, ~halves])


# ---------------------------------------------------------------------------
# The search
# ---------------------------------------------------------------------------

def search(sample: dict, halves: np.ndarray, settings: MappingSettings) -> dict:
    """
    Measure every rule of every family.

    Parameters:
        sample: From load_labelled_sample.
        halves: From random_halves.
        settings: The taxonomy's settings, three levels.

    Returns:
        dict with
            rules: one row per rule: family, cutoffs, and its ``summary`` on all organizations;
            totals: each rule's counts over all organizations;
            half_totals: each rule's counts over each half (rules x halves x counts).
    """
    rules, totals, half_totals = [], [], []
    for family, (rule, choices) in FAMILIES.items():
        print(f"  {family}: {len(choices):,} rules", flush=True)
        for cutoffs in choices:
            counts = match_counts(rule(sample, settings, *cutoffs), sample)
            rules.append({"family": family, "cutoffs": cutoffs})
            totals.append(counts.sum(axis=0))
            half_totals.append(halves @ counts)
    totals = np.array(totals)
    rules = pd.concat([pd.DataFrame(rules), summary(totals, halves.shape[1], settings)], axis=1)
    return {"rules": rules, "totals": totals, "half_totals": np.array(half_totals)}


def pick(rules: pd.DataFrame, goal: str, settings: MappingSettings) -> int | None:
    """The index of the best rule for a goal, or None if no rule reaches its precision floor."""
    precision, recall = f"{settings.checked_level} precision", f"{settings.checked_level} recall"
    if GOALS[goal] is None:
        return rules["F1"].idxmax()
    enough = rules[rules[precision] >= GOALS[goal] - 1e-6]
    return None if enough.empty else enough.sort_values([recall, precision]).index[-1]


def held_out(searched: dict, halves: np.ndarray, settings: MappingSettings) -> pd.DataFrame:
    """
    Pick each family's best rule on one half and measure it on the other, averaged over the halves.

    Returns:
        DataFrame with one row per (goal, family): n_halves (where a rule reached the goal), its ``summary`` on the
        other half, the change of each measure from the plain cutoff rule there ("change in ..."), and meets_bar.
    """
    families, n_orgs = searched["rules"]["family"], halves.shape[1]
    plain = families.index[families == PLAIN][0]
    on_half = [summary(searched["half_totals"][:, h], half.sum(), settings) for h, half in enumerate(halves)]
    on_other = [summary(searched["totals"] - searched["half_totals"][:, h], n_orgs - half.sum(), settings)
                for h, half in enumerate(halves)]

    rows = []
    for goal, family in itertools.product(GOALS, FAMILIES):
        measured, changes = [], []
        for here, other in zip(on_half, on_other):
            best = pick(here[families == family], goal, settings)
            if best is not None:
                measured.append(other.loc[best])
                changes.append(other.loc[best] - other.loc[plain])
        if measured:
            change = pd.DataFrame(changes).mean()
            rows.append({"goal": goal, "family": family, "n_halves": len(measured), **pd.DataFrame(measured).mean(),
                         **change.add_prefix("change in "), "meets_bar": meets_bar(change, settings)})
    return pd.DataFrame(rows)
