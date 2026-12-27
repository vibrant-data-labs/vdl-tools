"""
Which taxonomy entries each text matches
========================================

The adopted rule has three zones on the checked level (One Earth and Drawdown: Solution):

- accepted when Jev scores it at the top of the band or higher;
- decided by the checker inside the band;
- rejected below the band.

The levels above are not checked. They match by the plain cutoff rule, or because an entry under them matched.

The rules work on one matrix of scores (texts x entries), because tuning tries many cutoffs on the same scores.
To try other cutoffs, pass ``dataclasses.replace(settings, check_band=...)``.
"""

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings


# ---------------------------------------------------------------------------
# Scores and checker answers as matrices
# ---------------------------------------------------------------------------

def score_matrix(nodes: pd.DataFrame, units: pd.DataFrame, scores: pd.DataFrame,
                 settings: MappingSettings) -> dict:
    """
    Jev's scores as one matrix (texts x entries), with the taxonomy's shape.

    Parameters:
        nodes: From taxonomy.load_nodes.
        units: The texts, with activity_id and uid.
        scores: One row per (text, entry), with activity_id, node_id and prob. A missing score counts as 0.
        settings: The taxonomy's settings.

    Returns:
        dict with
            nodes: the entries, one per matrix column;
            units: the texts, one per matrix row, sorted so an organization's texts are together;
            S: the scores;
            parent: each entry's parent, as a column number (-1 for the top level);
            columns: each level's column numbers.
    """
    levels = settings.levels
    nodes = nodes.reset_index(drop=True)
    units = units.sort_values(["uid", UNIT_ID]).reset_index(drop=True)

    S = np.zeros((len(units), len(nodes)))
    rows, columns = matrix_positions(scores, units, nodes)
    S[rows, columns] = scores["prob"].to_numpy()

    # each entry's parent: the entry whose path is this one's without its last name
    paths = [tuple(name for name in path if isinstance(name, str)) for path in nodes[levels].to_numpy()]
    column_of = {path: i for i, path in enumerate(paths)}
    parent = np.array([column_of[path[:-1]] if len(path) > 1 else -1 for path in paths])

    return {"nodes": nodes, "units": units, "S": S, "parent": parent,
            "columns": {level: np.where(nodes["level"] == level)[0] for level in levels}}


def matrix_positions(pairs: pd.DataFrame, units: pd.DataFrame, nodes: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """The matrix row and column of each (text, entry) pair; stops on a text or entry that isn't there."""
    rows = pairs[UNIT_ID].map({unit: i for i, unit in enumerate(units[UNIT_ID])})
    columns = pairs["node_id"].map({node: i for i, node in enumerate(nodes["node_id"])})
    unknown = rows.isna() | columns.isna()
    if unknown.any():
        raise ValueError(f"{int(unknown.sum()):,} rows are about a text or an entry that is not in this run")
    return rows.to_numpy(dtype=int), columns.to_numpy(dtype=int)


def checker_yes(d: dict, checks: pd.DataFrame, settings: MappingSettings) -> np.ndarray:
    """
    Where the checker said yes (texts x entries). A pair it gave no answer on counts as no.

    Stops if a pair inside the band was never listed for the checker, as when the answers come from another
    run. ``checks`` may hold pairs outside the band (Drawdown's checker read a wider one); no rule uses them.
    """
    rows, columns = matrix_positions(checks, d["units"], d["nodes"])
    listed = np.zeros(d["S"].shape, dtype=bool)
    listed[rows, columns] = True

    low, high = settings.check_band
    in_band = np.zeros(d["S"].shape, dtype=bool)
    checked = d["columns"][settings.checked_level]
    in_band[:, checked] = (d["S"][:, checked] >= low) & (d["S"][:, checked] < high)
    never_listed = int((in_band & ~listed).sum())
    if never_listed:
        raise ValueError(f"{never_listed:,} pairs in the band were never listed for the checker")

    said_yes = (checks["answer"] == "yes").to_numpy()
    yes = np.zeros(d["S"].shape, dtype=bool)
    yes[rows[said_yes], columns[said_yes]] = True
    return yes


# ---------------------------------------------------------------------------
# Rules: each returns the matched entries (True/False, texts x entries)
# ---------------------------------------------------------------------------

def add_parents(matched: np.ndarray, d: dict, settings: MappingSettings) -> np.ndarray:
    """Every matched entry brings its parent, from the bottom level up."""
    matched = matched.copy()
    for level in reversed(settings.levels[1:]):
        for column in d["columns"][level]:
            matched[:, d["parent"][column]] |= matched[:, column]
    return matched


def tiered_rule(d: dict, main: tuple, fallback: tuple, child: tuple, settings: MappingSettings) -> np.ndarray:
    """
    Match on Jev's scores alone, with cutoffs that can differ by level.

    1. Every entry at the main cutoff or higher.
    2. For a text with none, every entry at the fallback cutoff or higher.
    3. Under each matched entry, the children at the child cutoff or higher.
    Every match brings its parents.

    Parameters:
        d: From score_matrix.
        main, fallback, child: One cutoff per level, top to bottom. The child cutoff of the top level is not used.
        settings: The taxonomy's settings.
    """
    S = d["S"]
    main_of, fallback_of = np.zeros(S.shape[1]), np.zeros(S.shape[1])          # each entry's cutoffs
    for i, level in enumerate(settings.levels):
        main_of[d["columns"][level]] = main[i]
        fallback_of[d["columns"][level]] = fallback[i]

    matched = S >= main_of
    nothing = ~matched.any(axis=1)
    matched[nothing] = S[nothing] >= fallback_of
    matched = add_parents(matched, d, settings)
    # from the top down, so a child added here can bring its own children
    for i, level in enumerate(settings.levels[1:], start=1):
        columns = d["columns"][level]
        matched[:, columns] |= matched[:, d["parent"][columns]] & (S[:, columns] >= child[i])
    return matched


def plain_cutoff_rule(d: dict, settings: MappingSettings) -> np.ndarray:
    """The tiered rule with the settings' three cutoffs, the same at every level."""
    n = len(settings.levels)
    return tiered_rule(d, (settings.main_cutoff,) * n, (settings.fallback_cutoff,) * n, (settings.child_cutoff,) * n,
                       settings)


def three_zone_rule(d: dict, yes: np.ndarray, settings: MappingSettings) -> np.ndarray:
    """
    The adopted rule: the checked level by zone, the levels above by the plain cutoff rule.

    Parameters:
        d: From score_matrix.
        yes: From checker_yes.
        settings: The taxonomy's settings.
    """
    low, high = settings.check_band
    checked = d["columns"][settings.checked_level]
    scores = d["S"][:, checked]
    matched = np.zeros(d["S"].shape, dtype=bool)
    matched[:, checked] = (scores >= high) | ((scores >= low) & yes[:, checked])
    matched = add_parents(matched, d, settings)

    # the levels above also keep the plain cutoff rule's matches
    plain = plain_cutoff_rule(d, settings)
    for level in settings.levels[:-1]:
        matched[:, d["columns"][level]] |= plain[:, d["columns"][level]]
    return matched


def matched_pairs(d: dict, matched: np.ndarray) -> pd.DataFrame:
    """The matched entries as a table: one row per (activity_id, node_id)."""
    rows, columns = np.where(matched)
    return pd.DataFrame({UNIT_ID: d["units"][UNIT_ID].to_numpy()[rows],
                         "node_id": d["nodes"]["node_id"].to_numpy()[columns]})
