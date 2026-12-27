"""
The organizations to label
==========================

Tuning needs three samples with no organization in common, drawn once and kept (``draw_samples``):

- **trial**: a few organizations with hard cases, to read in full before paying for the rest.
- **working**: the rules are chosen on these. It has two parts, "working 1" and "working 2", so the first can be
  labelled and read before the second is paid for.
- **test**: read once, at the end.

The working and test samples have the same number of organizations from each tenth of the funding ranking. They
come from the organizations with funding and at least one text. No paid calls.
"""

from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings, TuningSettings

SAMPLES = ("trial", "working 1", "working 2", "test")
SAMPLE_FILE = "sample_orgs.parquet"

# A text is a hard case when Jev is unsure about at least two checked-level entries (scores in this range), or
# scores two entries with the same parent nearly alike
UNSURE = (0.3, 0.7)
MIN_UNSURE = 2
NEARLY_ALIKE = 0.1
# The trial's organizations have this many texts, few enough to read in full
TRIAL_TEXTS = (3, 8)


def funding_pool(orgs: pd.DataFrame, units: pd.DataFrame) -> pd.DataFrame:
    """The organizations a sample can come from, with ``funding_tenth`` (1 = the least funding, 10 = the most)."""
    has_text = orgs["uid"].isin(set(units["uid"]))
    pool = orgs.loc[has_text & (orgs["Funding"] > 0), ["uid", "Organization", "Funding"]].copy()
    pool["funding_tenth"] = pd.qcut(pool["Funding"], q=10, labels=False) + 1
    return pool


def draw_per_tenth(pool: pd.DataFrame, per_tenth: int, seed: int, used: set[str]) -> pd.DataFrame:
    """Draw ``per_tenth`` organizations from each funding tenth, leaving out the ones already ``used``."""
    left = pool[~pool["uid"].isin(used)]
    return pd.concat([left[left["funding_tenth"] == tenth].sample(n=per_tenth, random_state=seed)
                      for tenth in range(1, 11)])


# ---------------------------------------------------------------------------
# The trial: hard cases
# ---------------------------------------------------------------------------

def hard_texts(checked_scores: pd.DataFrame) -> set[str]:
    """
    The texts with hard cases (see UNSURE and NEARLY_ALIKE).

    Parameters:
        checked_scores: Jev's scores on checked-level entries, from the low end of UNSURE up, with activity_id,
            node_id, prob and parent (the entry above).
    """
    low, high = UNSURE
    n_unsure = checked_scores[checked_scores["prob"] <= high].groupby(UNIT_ID).size()
    unsure = set(n_unsure.index[n_unsure >= MIN_UNSURE])

    # every two entries of one text under the same parent, each pair once
    pairs = checked_scores.merge(checked_scores, on=[UNIT_ID, "parent"], suffixes=("", "_2"))
    pairs = pairs[pairs["node_id"] < pairs["node_id_2"]]
    alike = (pairs["prob"] - pairs["prob_2"]).abs() <= NEARLY_ALIKE
    return unsure | set(pairs.loc[alike, UNIT_ID])


def pick_trial(pool: pd.DataFrame, units: pd.DataFrame, scores: pd.DataFrame, nodes: pd.DataFrame,
               settings: MappingSettings, tuning: TuningSettings) -> pd.DataFrame:
    """The organizations with the largest share of hard texts, taking turns between the top-level entries."""
    # only organizations with a readable number of texts
    n_texts = units.groupby("uid").size()
    candidates = pool.assign(n_texts=pool["uid"].map(n_texts))
    candidates = candidates[candidates["n_texts"].between(*TRIAL_TEXTS)]

    # Jev's scores from the low end of "unsure" up, with each entry's place in the taxonomy
    scores = scores.loc[scores["prob"] >= UNSURE[0], [UNIT_ID, "node_id", "prob"]]
    scores = scores.merge(units[[UNIT_ID, "uid"]], on=UNIT_ID).merge(
        nodes[["node_id", "level", *settings.levels]], on="node_id")

    # how many of each organization's texts are hard
    middle_level = settings.levels[-2]
    checked = scores[scores["level"] == settings.checked_level].rename(columns={middle_level: "parent"})
    is_hard = units[UNIT_ID].isin(hard_texts(checked[[UNIT_ID, "node_id", "prob", "parent"]]))
    n_hard = units[is_hard].groupby("uid").size()
    candidates["n_hard_texts"] = candidates["uid"].map(n_hard).fillna(0).astype(int)
    candidates["hard_share"] = candidates["n_hard_texts"] / candidates["n_texts"]

    # each organization's main top-level entry: the highest sum of scores over its texts
    top = settings.top_level
    top_sums = scores[scores["level"] == top].groupby(["uid", top])["prob"].sum().reset_index()
    main = top_sums.sort_values("prob", ascending=False).drop_duplicates("uid").set_index("uid")[top]
    candidates["main_entry"] = candidates["uid"].map(main)

    # hardest first, ties in random order; then one per top-level entry in turn
    candidates = candidates.sample(frac=1, random_state=tuning.sample_seed)
    candidates = candidates.sort_values(["hard_share", "n_hard_texts"], ascending=False, kind="stable")
    candidates = candidates[candidates["main_entry"].notna()]
    turn = candidates.groupby("main_entry").cumcount()
    place = candidates["main_entry"].map({name: i for i, name in enumerate(nodes.loc[nodes["level"] == top, "name"])})
    in_turn = candidates.assign(turn=turn, place=place).sort_values(["turn", "place"])
    return in_turn.head(tuning.trial_orgs).drop(columns=["turn", "place"])


# ---------------------------------------------------------------------------
# All samples
# ---------------------------------------------------------------------------

def draw_samples(orgs: pd.DataFrame, units: pd.DataFrame, scores: pd.DataFrame, nodes: pd.DataFrame,
                 settings: MappingSettings, tuning: TuningSettings, folder: Path,
                 used: set[str] = frozenset()) -> pd.DataFrame:
    """
    Draw every sample, or read them back if ``folder`` already has them.

    Parameters:
        orgs: The organizations, with uid, Organization and Funding.
        units: Their texts.
        scores: Jev's scores on those texts (from 0.3 up is enough).
        nodes: From taxonomy.load_nodes.
        settings, tuning: The taxonomy's settings.
        folder: Where the samples are kept.
        used: Organizations of earlier samples, which are left out.

    Returns:
        DataFrame with one row per organization: uid, Organization, Funding, funding_tenth, sample (one of SAMPLES),
        drawn_on, and for the trial why it was picked.
    """
    sample_file = Path(folder) / SAMPLE_FILE
    if sample_file.exists():
        return pd.read_parquet(sample_file)

    pool = funding_pool(orgs, units)
    pool_units = units[units["uid"].isin(set(pool["uid"]))]
    print(f"{len(pool):,} of {len(orgs):,} organizations have funding and at least one text; "
          f"{pool['uid'].isin(used).sum():,} of them were in an earlier sample")

    available = pool[~pool["uid"].isin(used)]
    trial = pick_trial(available, pool_units, scores, nodes, settings, tuning).assign(sample="trial")
    used = set(used) | set(trial["uid"])

    # the working sample is drawn in one go; the first few of each tenth, in random order, are its first part
    working = draw_per_tenth(pool, tuning.first_per_tenth + tuning.rest_per_tenth, tuning.sample_seed + 1, used)
    working = working.sample(frac=1, random_state=tuning.sample_seed + 1)
    is_first = working.groupby("funding_tenth").cumcount() < tuning.first_per_tenth
    working["sample"] = np.where(is_first, "working 1", "working 2")
    used |= set(working["uid"])

    test = draw_per_tenth(pool, tuning.test_per_tenth, tuning.sample_seed + 2, used).assign(sample="test")

    samples = pd.concat([trial, working, test], ignore_index=True)
    samples = samples.sort_values(["sample", "funding_tenth", "uid"],
                                  key=lambda column: column.map(SAMPLES.index) if column.name == "sample" else column)
    samples = samples.reset_index(drop=True).assign(drawn_on=date.today().isoformat())
    if samples["uid"].duplicated().any():
        raise ValueError("The samples have an organization in common")
    sample_file.parent.mkdir(parents=True, exist_ok=True)
    samples.to_parquet(sample_file, index=False)
    print(f"Drew {samples['sample'].value_counts().reindex(SAMPLES).to_dict()}; written to {sample_file}")
    return samples
