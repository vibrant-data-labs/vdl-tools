"""
Which scores should the checker read?
=====================================

The adopted rule accepts an entry from the top of the band up, asks the checker inside the band, and rejects below it.
This file chooses the band on a labelled sample:

1. ``check_labelled_sample`` has the checker read every entry on the labeller's list, once (the only paid step).
2. ``try_bands`` measures every band from those answers.
3. ``suggest_band`` applies the choice rule on the whole sample. It also applies it on random halves and measures each
   pick on the other half: the honest numbers for a band chosen this way.
4. ``floor_steps`` and ``full_run_costs`` show what each lower floor finds, and what it costs on all organizations.

The project lead adopts a band, and may stop at a higher floor because of its cost: the choice rule doesn't look at cost.
"""

from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.band_checker import run_checker
from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import checker_yes, plain_cutoff_rule, three_zone_rule
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import SEED, middle_95, to_orgs
from vdl_tools.shared_tools.taxonomy_mapping.engine.rule_search import match_counts, meets_bar, summary
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings, TuningSettings

# The sample's requests list other entries than a full run's, so they need their own ids (see band_checker.py)
REQUEST_PREFIX = "tuning::"

# The bands tried: every floor with every top. CHECK_ALL is a top above every score: nothing is accepted unread.
CHECK_ALL = 1.01
FLOORS = (0.5, 0.45, 0.4, 0.35, 0.3, 0.25, 0.2, 0.15, 0.1)
TOPS = (0.6, 0.7, 0.8, 0.85, 0.9, 0.95, CHECK_ALL)

# The floor finds this share of the extra right matches: those the lowest floor finds and the highest one misses.
# A judgment call: on both One Earth's and Drawdown's sample, any share from 0.85 to 0.93 gives a floor of 0.2.
SHARE_FOUND = 0.9

N_RESAMPLES = 1000


def check_labelled_sample(units: pd.DataFrame, scores: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                          settings: MappingSettings, tuning: TuningSettings, folder: Path,
                          cap_usd: float | None = None, run: bool = False) -> dict | None:
    """The checker's answers on every checked-level entry of the labeller's list (see band_checker.run_checker)."""
    everything = replace(settings, check_band=(tuning.list_floor, CHECK_ALL))
    return run_checker(units, scores, nodes, deepest_entries, everything, folder, cap_usd=cap_usd, run=run,
                       request_prefix=REQUEST_PREFIX)


def try_bands(sample: dict, checks: pd.DataFrame, settings: MappingSettings) -> dict[tuple[float, float], dict]:
    """
    Measure every band. Stops if the checker didn't read every entry from the lowest floor up.

    Parameters:
        sample: From rule_search.load_labelled_sample.
        checks: The checker's answers on the sample.
        settings: The taxonomy's settings.

    Returns:
        {(floor, top): dict}, each with arrays that have one row per organization: "counts" (rule_search.match_counts),
        "calls" (the texts with an entry in the band, one call each) and "read" (the entries in the band).
    """
    yes = checker_yes(sample, checks, replace(settings, check_band=(min(FLOORS), max(TOPS))))
    scores = sample["S"][:, sample["columns"][settings.checked_level]]
    tried = {}
    for floor in FLOORS:
        for top in TOPS:
            in_band = (scores >= floor) & (scores < top)
            matched = three_zone_rule(sample, yes, replace(settings, check_band=(floor, top)))
            tried[(floor, top)] = {"counts": match_counts(to_orgs(matched, sample), sample),
                                   "calls": np.add.reduceat(in_band.any(axis=1).astype(int), sample["starts"]),
                                   "read": np.add.reduceat(in_band.sum(axis=1), sample["starts"])}
    return tried


def checker_prices(costs: pd.DataFrame, checks: pd.DataFrame) -> tuple[float, float]:
    """What the checker costs per call and per entry read, fitted on the sample's calls."""
    n_read = costs[UNIT_ID].map(checks.groupby(UNIT_ID).size())
    per_call = np.ones(len(costs))
    prices = np.linalg.lstsq(np.column_stack([per_call, n_read]), costs["cost_usd"].to_numpy(), rcond=None)[0]
    return float(prices[0]), float(prices[1])


def right_matches(band: dict) -> np.ndarray:
    """Each organization's right matches at the checked level: the middle one of that level's three counts."""
    return band["counts"][:, -3]


def matches(band: dict) -> np.ndarray:
    """Each organization's matches at the checked level."""
    return band["counts"][:, -4]


# ---------------------------------------------------------------------------
# The choice rule
# ---------------------------------------------------------------------------

def choose_top(tried: dict, orgs: np.ndarray, rng: np.random.Generator) -> float:
    """
    The top of the band: the most right matches among the tops whose precision is not clearly below the best one's.

    "Clearly below": the 95% range of the difference, on the same resampled organizations, is all below 0. On a tie, the
    top with the fewest calls. All tops are compared at the lowest floor, so they use the same checker answers.
    """
    lowest = min(FLOORS)
    right = np.column_stack([right_matches(tried[(lowest, top)])[orgs] for top in TOPS])
    matched = np.column_stack([matches(tried[(lowest, top)])[orgs] for top in TOPS])
    calls = [tried[(lowest, top)]["calls"][orgs].sum() for top in TOPS]
    best = np.argmax(right.sum(axis=0) / matched.sum(axis=0))

    # how often each organization is drawn in each resample
    n = len(orgs)
    drawn = np.stack([np.bincount(rng.integers(0, n, n), minlength=n) for _ in range(N_RESAMPLES)])
    precision = (drawn @ right) / (drawn @ matched)
    highest_difference = np.percentile(precision - precision[:, [best]], 97.5, axis=0)
    not_clearly_below = [i for i in range(len(TOPS)) if highest_difference[i] >= 0]
    return TOPS[min(not_clearly_below, key=lambda i: (-right[:, i].sum(), calls[i]))]


def choose_floor(tried: dict, orgs: np.ndarray, top: float) -> float:
    """The floor: the highest one that finds SHARE_FOUND of the extra right matches."""
    # FLOORS goes from the highest to the lowest
    right = np.array([right_matches(tried[(floor, top)])[orgs].sum() for floor in FLOORS])
    enough = right[0] + SHARE_FOUND * (right[-1] - right[0])
    return FLOORS[int(np.argmax(right >= enough))]


def suggest_band(sample: dict, tried: dict, halves: np.ndarray, settings: MappingSettings) -> dict:
    """
    The band the choice rule picks on all organizations, and how well bands picked this way do on others.

    Parameters:
        sample: From rule_search.load_labelled_sample.
        tried: From try_bands.
        halves: From rule_search.random_halves.
        settings: The taxonomy's settings.

    Returns:
        dict with
            band: (floor, top), picked on all organizations;
            picks: one row per half: the floor and top picked on it, their ``summary`` on the other half, and the
                changes from the plain cutoff rule there ("change in ...");
            meets_bar: whether the average change meets the agreed bar.
    """
    plain = match_counts(to_orgs(plain_cutoff_rule(sample, settings), sample), sample)

    def choose(orgs: np.ndarray, seed: int) -> tuple[float, float]:
        top = choose_top(tried, orgs, np.random.default_rng(seed))
        return choose_floor(tried, orgs, top), top

    picks = []
    for h, half in enumerate(halves):
        band = choose(np.where(half)[0], SEED + h)
        both = np.stack([tried[band]["counts"][~half].sum(axis=0), plain[~half].sum(axis=0)])
        with_band, with_plain = summary(both, (~half).sum(), settings).iloc
        picks.append({"floor": band[0], "top": band[1], **with_band,
                      **(with_band - with_plain).add_prefix("change in ")})
    picks = pd.DataFrame(picks)
    change = picks.filter(like="change in ").mean().rename(lambda name: name.removeprefix("change in "))
    return {"band": choose(np.arange(halves.shape[1]), SEED), "picks": picks, "meets_bar": meets_bar(change, settings)}


# ---------------------------------------------------------------------------
# What a lower floor finds, and what it costs
# ---------------------------------------------------------------------------

def floor_steps(tried: dict, top: float, prices: tuple[float, float]) -> pd.DataFrame:
    """
    Each step down of the floor, on the whole sample, with the top fixed.

    Returns:
        DataFrame with floor, from_floor, extra_calls, extra_read, extra_right (with right_lo and right_hi, the 95%
        range from resampling organizations), extra_wrong, usd_per_right, and share_found (of the extra right matches
        that the lowest floor finds; the rule picks the first floor with SHARE_FOUND).
    """
    n = len(tried[(FLOORS[0], top)]["calls"])
    draws = np.random.default_rng(SEED).integers(0, n, (N_RESAMPLES, n))
    rows = []
    for above, below in zip(FLOORS[:-1], FLOORS[1:]):
        a, b = tried[(above, top)], tried[(below, top)]
        extra_right = right_matches(b) - right_matches(a)
        n_right, n_matches = extra_right.sum(), (matches(b) - matches(a)).sum()
        n_calls, n_read = (b["calls"] - a["calls"]).sum(), (b["read"] - a["read"]).sum()
        right_lo, right_hi = middle_95(extra_right[draws].sum(axis=1))
        rows.append({"floor": below, "from_floor": above, "extra_calls": int(n_calls), "extra_read": int(n_read),
                     "extra_right": int(n_right), "right_lo": right_lo, "right_hi": right_hi,
                     "extra_wrong": int(n_matches - n_right),
                     "usd_per_right": (prices[0] * n_calls + prices[1] * n_read) / n_right if n_right > 0 else np.nan})
    steps = pd.DataFrame(rows)
    steps["share_found"] = steps["extra_right"].cumsum() / steps["extra_right"].sum()
    return steps


def full_run_costs(scores: pd.DataFrame, nodes: pd.DataFrame, top: float, prices: tuple[float, float],
                   settings: MappingSettings) -> pd.DataFrame:
    """What each floor would cost on every text of a full run: floor, calls, read, usd. ``scores`` are Jev's."""
    checked = nodes.loc[nodes["level"] == settings.checked_level, "node_id"]
    below_top = scores[scores["node_id"].isin(checked) & (scores["prob"] >= min(FLOORS)) & (scores["prob"] < top)]
    rows = []
    for floor in FLOORS:
        in_band = below_top[below_top["prob"] >= floor]
        calls, read = in_band[UNIT_ID].nunique(), len(in_band)
        rows.append({"floor": floor, "calls": calls, "read": read, "usd": prices[0] * calls + prices[1] * read})
    return pd.DataFrame(rows)
