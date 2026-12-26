"""
How good a mapping is: the measures the reports share
=====================================================

- ``load_test_sample``  the labelled organizations, their texts and the mapping's matches on them.
- ``rates``             precision and recall with 95% ranges, and the change between versions of a mapping.
- ``depth_outcome``     where a test organization's mapping ends, judged by the labels.
- ``deepest_level``     how deep each organization's matches go (no labels needed).
- ``shares``            outcomes as shares of organizations and of funding.

An organization matches an entry if any of its texts does. No paid calls. Moved from oneearth/jev/solutions
(quality_report.py, rule_search.py).
"""

import json
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import (
    checker_yes,
    matrix_positions,
    score_matrix,
    three_zone_rule,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import read_record, read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

N_RESAMPLES = 2000         # how often the test organizations are drawn again for the 95% ranges
SEED = 2026
MIN_YES = 20               # with fewer matches the labeller calls right, a number is too thin to read

BY_COUNT, BY_FUNDING = "% of organizations", "% of funding"


# ---------------------------------------------------------------------------
# Matches per organization
# ---------------------------------------------------------------------------

def add_organizations(d: dict) -> dict:
    """Add the organizations to a score matrix: "orgs" (in row order) and "starts" (each one's first text)."""
    uids = d["units"]["uid"]
    orgs = uids.drop_duplicates()              # the texts are sorted, so an organization's texts are together
    return {**d, "orgs": orgs.tolist(), "starts": orgs.index.to_numpy()}


def to_orgs(matched: np.ndarray, d: dict) -> np.ndarray:
    """Matches per organization (organizations x entries) from matches per text."""
    return np.logical_or.reduceat(matched, d["starts"], axis=0)


def matches_from_paths(paths: pd.DataFrame, d: dict, uids: list[str], settings: MappingSettings) -> np.ndarray:
    """The export's matches for these organizations (organizations x entries): each path's entry and its parents."""
    top, middle, checked = settings.levels
    column_of = {path: i for i, path in enumerate(d["nodes"][settings.levels].fillna("").itertuples(index=False, name=None))}
    row_of = {uid: i for i, uid in enumerate(uids)}
    matched = np.zeros((len(uids), len(d["nodes"])), dtype=bool)
    paths = paths[paths["id"].isin(row_of)]
    for uid, top_name, middle_name, checked_name in zip(paths["id"], paths[top], paths[middle], paths[checked]):
        row = row_of[uid]
        matched[row, column_of[(top_name, "", "")]] = True
        if isinstance(middle_name, str):
            middle_name = middle_name.removeprefix(f"{top_name}: ")     # the export writes "Pillar: Sub-Pillar"
            matched[row, column_of[(top_name, middle_name, "")]] = True
            if isinstance(checked_name, str):
                matched[row, column_of[(top_name, middle_name, checked_name)]] = True
    return matched


# ---------------------------------------------------------------------------
# The test sample
# ---------------------------------------------------------------------------

def load_test_sample(label_run: dict, settings: MappingSettings) -> dict:
    """
    The labelled organizations, and what the mapping matched them to.

    Stops if the match rule gives other matches than the export of the run they were measured on.

    Parameters:
        label_run: From the run's record: "labels_folder" (the labeller's answers, with the texts and Jev's
            scores it was given) and "measured_on" (the folder of the run the labels were compared with).
        settings: The taxonomy's settings.

    Returns:
        The score matrix of the sample (match_rules.score_matrix) with "orgs" and "starts", and
            record: the labelling run's own record;
            labels: the labeller's answers, one per (text, entry), with uid;
            labelled_texts, labelled: where it said yes, per text and per organization;
            checks: the checker's answers on these texts;
            matched_texts, matched: the mapping's matches, per text and per organization;
            funding: each organization's funding;
            draws: the organizations of each resample.
    """
    labels_folder, measured_on = Path(label_run["labels_folder"]), Path(label_run["measured_on"])
    files = read_record(measured_on)["files"]
    d = score_matrix(read_table(measured_on, files["nodes"]), pd.read_parquet(labels_folder / "units.parquet"),
                     pd.read_parquet(labels_folder / "jev_scores.parquet"), settings)
    d = add_organizations(d)

    labels = pd.read_parquet(labels_folder / "activity_labels.parquet").merge(d["units"][[UNIT_ID, "uid"]], on=UNIT_ID)
    rows, columns = matrix_positions(labels, d["units"], d["nodes"])
    said_yes = (labels["answer"] == "yes").to_numpy()
    labelled_texts = np.zeros(d["S"].shape, dtype=bool)
    labelled_texts[rows[said_yes], columns[said_yes]] = True

    checks = read_table(measured_on, files["checks"])
    checks = checks[checks[UNIT_ID].isin(set(d["units"][UNIT_ID]))]
    matched_texts = three_zone_rule(d, checker_yes(d, checks, settings), settings)
    matched = to_orgs(matched_texts, d)
    paths = pd.read_parquet(measured_on / "export" / settings.export_files["paths"])
    if (matched != matches_from_paths(paths, d, d["orgs"], settings)).any():
        raise ValueError(f"The match rule doesn't give the test organizations' matches in the export of {measured_on}")

    funding = read_table(measured_on, files["orgs"], ["uid", "Funding"]).set_index("uid")["Funding"]
    n = len(d["orgs"])
    return {**d, "record": json.loads((labels_folder / "run.json").read_text()), "labels_folder": labels_folder,
            "labels": labels, "labelled_texts": labelled_texts, "labelled": to_orgs(labelled_texts, d),
            "checks": checks, "matched_texts": matched_texts, "matched": matched,
            "funding": funding.reindex(d["orgs"]).fillna(0).to_numpy(),
            "draws": np.random.default_rng(SEED).integers(0, n, (N_RESAMPLES, n))}


# ---------------------------------------------------------------------------
# Precision and recall, with 95% ranges from resampling organizations
# ---------------------------------------------------------------------------

def org_counts(matched: np.ndarray, labelled: np.ndarray, columns: np.ndarray) -> np.ndarray:
    """Per organization, on these entries: how many are matched, matched and right, and right."""
    m, y = matched[:, columns], labelled[:, columns]
    return np.stack([m.sum(1), (m & y).sum(1), y.sum(1)], axis=1).astype(float)


def precision_recall(counts: np.ndarray) -> np.ndarray:
    """Precision and recall in percent, from counts of (matched, matched and right, right)."""
    matched, both, right = counts[..., 0], counts[..., 1], counts[..., 2]
    with np.errstate(invalid="ignore", divide="ignore"):            # nothing matched or nothing right: no value
        return 100 * np.stack([both / matched, both / right], axis=-1)


def rates(counts: dict[str, np.ndarray], draws: np.ndarray) -> pd.DataFrame:
    """
    Precision and recall of each version, and its change from the first version, with 95% ranges.

    Parameters:
        counts: {version: counts per organization, from org_counts}. All versions have the same organizations.
        draws: The organizations of each resample. Every version uses the same ones, so a change is paired.

    Returns:
        DataFrame with one row per (version, measure): value, lo, hi in percent; change, change_lo, change_hi in
        points; n_right, how many matches the labeller calls right.
    """
    values = {version: precision_recall(c.sum(0)) for version, c in counts.items()}
    resampled = {version: precision_recall(c[draws].sum(1)) for version, c in counts.items()}
    first = next(iter(counts))
    rows = []
    for version, c in counts.items():
        for k, measure in enumerate(("precision", "recall")):
            lo, hi = middle_95(resampled[version][:, k])
            change_lo, change_hi = middle_95(resampled[version][:, k] - resampled[first][:, k])
            rows.append({"version": version, "measure": measure, "value": values[version][k], "lo": lo, "hi": hi,
                         "change": values[version][k] - values[first][k], "change_lo": change_lo,
                         "change_hi": change_hi, "n_right": int(c[:, 2].sum())})
    return pd.DataFrame(rows)


def middle_95(resampled: np.ndarray) -> tuple[float, float]:
    """The middle 95% of resampled values; no range if there is no value at all."""
    if np.isnan(resampled).all():
        return np.nan, np.nan
    low, high = np.nanpercentile(resampled, [2.5, 97.5])
    return low, high


def rates_by_level(versions: dict[str, np.ndarray], test: dict) -> pd.DataFrame:
    """``rates`` at each level, for matches per test organization, with a "level" column."""
    return pd.concat([rates({name: org_counts(m, test["labelled"], columns) for name, m in versions.items()},
                            test["draws"]).assign(level=level)
                      for level, columns in test["columns"].items()], ignore_index=True)


def pick(table: pd.DataFrame, **where) -> pd.Series:
    """The one row of ``table`` with these values, e.g. pick(rates, level="Solution", measure="recall")."""
    for column, value in where.items():
        table = table[table[column] == value]
    if len(table) != 1:
        raise ValueError(f"{len(table)} rows for {where}")
    return table.iloc[0]


def axis_start(table: pd.DataFrame, step: int = 10) -> float:
    """Where a percent axis can start so every value and range shows."""
    return float(np.floor(table[["lo", "value"]].min().min() / step) * step)


def change_text(row: pd.Series) -> str:
    """'+12.9 points (range +9.1 to +16.7; a real change)', from one row of ``rates``."""
    def bound(x):                                       # a bound near 0 gets two decimals
        return f"{x:+.2f}" if round(x, 1) == 0 else f"{x:+.1f}"
    verdict = "could be chance" if row["change_lo"] <= 0 <= row["change_hi"] else "a real change"
    return f"{row['change']:+.1f} points (range {bound(row['change_lo'])} to {bound(row['change_hi'])}; {verdict})"


# ---------------------------------------------------------------------------
# How deep the matches go
# ---------------------------------------------------------------------------

def stop_words(settings: MappingSettings) -> str:
    """The levels above the checked one, e.g. "a Pillar or a Sub-Pillar"."""
    return " or ".join(f"a {level}" for level in settings.levels[:-1])


def test_outcomes(settings: MappingSettings) -> list[str]:
    """Where a test organization's mapping can end, best first."""
    checked, stops = settings.checked_level, stop_words(settings)
    return [f"reaches a correct {checked}", f"reaches only wrong {checked}s", f"stops at {stops}, though a {checked} fits",
            f"stops at {stops}; no {checked} fits", "no match"]


def depth_outcomes(settings: MappingSettings) -> list[str]:
    """Where any organization's mapping can end, deepest first."""
    top, middle, checked = settings.levels
    return [f"reaches a {checked}", f"stops at a {middle}", f"stops at the {top}", "no match"]


def depth_outcome(matched: np.ndarray, test: dict, settings: MappingSettings, top_name: str | None = None) -> pd.Series:
    """
    Where each test organization's mapping ends (one of ``test_outcomes``), judged by the labels.

    With ``top_name``, only that top-level entry's part of the taxonomy counts, and only the organizations the
    mapping or the labeller puts there. "no match" then means the labeller puts it there and the mapping doesn't.
    """
    nodes = test["nodes"]
    kept = np.ones(len(nodes), dtype=bool) if top_name is None else (nodes[settings.top_level] == top_name).to_numpy()
    checked = (nodes["level"] == settings.checked_level).to_numpy()[kept]
    m, y = matched[:, kept], test["labelled"][:, kept]
    reaches = m[:, checked].any(1)
    reaches_right = (m & y)[:, checked].any(1)
    one_fits = y[:, checked].any(1)
    names = test_outcomes(settings)
    outcome = np.select([reaches_right, reaches, m.any(1) & one_fits, m.any(1)], names[:4], names[4])
    return pd.Series(outcome, index=test["orgs"])[m.any(1) | y.any(1) | (top_name is None)]


def deepest_level(matched: np.ndarray, d: dict, settings: MappingSettings) -> np.ndarray:
    """How deep each organization's matches go (one of ``depth_outcomes``)."""
    *reached, nothing = depth_outcomes(settings)
    outcome = np.full(len(matched), nothing, dtype=object)
    for level, name in zip(settings.levels, reversed(reached)):         # top level first, so the deepest wins
        outcome[matched[:, d["columns"][level]].any(1)] = name
    return outcome


def shares(outcome, order: list[str], funding=None) -> pd.DataFrame:
    """
    Each outcome's share of organizations and, with ``funding``, of funding.

    Returns:
        DataFrame with weight, outcome, rank (the outcome's place in ``order``) and share (0 to 1).
    """
    weights = {BY_COUNT: np.ones(len(outcome))}
    if funding is not None:
        weights[BY_FUNDING] = np.asarray(funding, dtype=float)
    rows = []
    for name, weight in weights.items():
        share = pd.Series(weight).groupby(np.asarray(outcome)).sum() / weight.sum()
        rows += [{"weight": name, "outcome": o, "rank": rank, "share": float(share.get(o, 0.0))}
                 for rank, o in enumerate(order)]
    return pd.DataFrame(rows)
