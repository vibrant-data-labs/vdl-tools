"""
The numbers behind each tuning choice
=====================================

Tuning is a series of choices. ``measure_tuning`` measures each one on the labelled sample and saves its tables in the
run's ``tuning`` folder, where the Tuning Report (reports/tuning_report.py) reads them:

- **method**: the adopted band against Jev alone, and what each zone of scores holds.
- **rules**: every rule without a checker, on the sample and on held-out halves.
- **bands**: every band, what each step down of the floor adds, and the bands picked on random halves.
- **levels**: at each level, what a check could still fix.
- **lines**: counting only core lines of work first, or leaving minor ones out.
- one part for each trial or test of a check on another level (``level_check``).

A part that is already saved is kept, so the numbers a decision was based on don't change when the method does. To measure
one again, name it in ``again``. No paid calls.
"""

import json
from dataclasses import replace
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine import band_choice, rule_search
from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import (
    add_parents,
    checker_yes,
    matrix_positions,
    plain_cutoff_rule,
    score_matrix,
    three_zone_rule,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import (
    N_RESAMPLES,
    SEED,
    add_organizations,
    rates_by_level,
    to_orgs,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import model_name
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import RECORD_FILE, TABLE_FILES, read_record, read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

TUNING_FOLDER = "tuning"                     # inside the run's folder
SAMPLE_TABLE = "sample"                      # one row: the sample, the models and the band

# The versions compared, as the saved tables name them
JEV_ALONE, METHOD = "jev alone", "method"
CORE_FIRST, NO_MINOR = "core first", "no minor"
FREE_CUTOFF, WITH_CHECK = "free cutoff", "with check"
NARROWEST = "narrowest band"                 # the checker reads from the highest floor tried, up to the method's top

# The free alternatives to a check on another level: accept its entries from one of these Jev scores
FREE_CUTOFFS = (0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9)

# Core lines first: a line counts only if the organization has no match from a line with a lower number
LINE_ORDER = {"core": 1, "description": 1, "secondary": 2, "minor": 3}


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------

def load_sample(label_folders: list[Path], nodes: pd.DataFrame, settings: MappingSettings) -> dict:
    """The labelled sample (rule_search.load_labelled_sample) with "draws", the organizations of each resample."""
    sample = rule_search.load_labelled_sample(label_folders, nodes, settings)
    n = len(sample["orgs"])
    return {**sample, "draws": np.random.default_rng(SEED).integers(0, n, (N_RESAMPLES, n))}


def read_costs(checks_file: Path) -> pd.DataFrame:
    """What each checker call cost, with its text's id, from the usage table beside its answers."""
    costs = pd.read_parquet(Path(checks_file).parent / "usage.parquet")
    if "new_call" in costs:                             # an answer from the cache cost nothing then
        costs = costs[costs["new_call"]]
    if UNIT_ID not in costs:                            # a request's id is "prefix::text id"
        costs = costs.assign(**{UNIT_ID: costs["given_id"].str.split("::").str[-1]})
    return costs


def load_full_run(folder: Path, settings: MappingSettings) -> dict:
    """
    The run's own tables, finished or not.

    Returns:
        dict with nodes and scores (Jev's). Once the checker has read every text also d (the score matrix of all texts, with
        their organizations and lines of work), matched (its matches per text) and funding (per organization).
    """
    # an unfinished run has no record yet; an earlier one can have its tables under other names
    files = read_record(folder)["files"] if (Path(folder) / RECORD_FILE).exists() else TABLE_FILES
    run = {"nodes": read_table(folder, files["nodes"]), "scores": read_table(folder, files["scores"])}
    if not (Path(folder) / files["checks"]).exists():
        return run
    units = read_table(folder, files["units"], [UNIT_ID, "uid", "unit_kind", "prominence"])
    d = add_organizations(score_matrix(run["nodes"], units, run["scores"], settings))
    checks = read_table(folder, files["checks"])
    funding = read_table(folder, files["orgs"], ["uid", "Funding"]).set_index("uid")["Funding"]
    return {**run, "d": d, "checks": checks, "matched": three_zone_rule(d, checker_yes(d, checks, settings), settings),
            "n_orgs": len(funding), "all_funding": funding.sum(), "funding": funding.reindex(d["orgs"]).fillna(0).to_numpy()}


# ---------------------------------------------------------------------------
# Decision 2: the checker against Jev alone
# ---------------------------------------------------------------------------

def measure_method(sample: dict, matched: np.ndarray, sources: dict, settings: MappingSettings) -> dict[str, pd.DataFrame]:
    """The method against Jev alone at each level, the sample's facts, and what each zone of Jev's score holds."""
    versions = {JEV_ALONE: to_orgs(plain_cutoff_rule(sample, settings), sample), METHOD: to_orgs(matched, sample)}
    columns = sample["columns"][settings.checked_level]
    scores, right = sample["S"][:, columns], sample["labelled_texts"][:, columns]
    low, high = settings.check_band
    zones = {"reject": scores < low, "check": (scores >= low) & (scores < high), "accept": scores >= high}
    zones = pd.DataFrame([{"zone": name, "pairs": int(zone.sum()), "right": int(right[zone].sum())}
                          for name, zone in zones.items()])

    labeller = json.loads((Path(sources["labels"][0]) / "run.json").read_text())
    checker = json.loads((Path(sources["checks"]).parent / "run.json").read_text())
    on_list = scores >= labeller["list_floor"]
    facts = {"n_orgs": len(sample["orgs"]), "n_texts": len(sample["units"]), "low": low, "high": high,
             "list_floor": labeller["list_floor"], "listed_pairs": int(on_list.sum()),
             "right_not_listed": int(right[~on_list].sum()),
             "labeller": model_name(labeller["model"], labeller["effort"]), "labeller_version": labeller["prompt_version"],
             "checker": model_name(checker["model"], checker["effort"]), "checker_version": checker["check_version"],
             "measured_on": date.today().isoformat()}
    return {SAMPLE_TABLE: pd.DataFrame([facts]), "method_zones": zones, "method_rates": rates_by_level(versions, sample)}


# ---------------------------------------------------------------------------
# Decision 2, the alternative: rules without a checker
# ---------------------------------------------------------------------------

def measure_rules(sample: dict, halves: np.ndarray, settings: MappingSettings) -> dict[str, pd.DataFrame]:
    """Every rule on Jev's scores alone (rule_search.search), and the best of each family on held-out halves."""
    searched = rule_search.search(sample, halves, settings)
    rules = searched["rules"].assign(cutoffs=searched["rules"]["cutoffs"].map(str))
    return {"rules": rules, "rules_held_out": rule_search.held_out(searched, halves, settings)}


# ---------------------------------------------------------------------------
# Decision 2: which scores the checker reads
# ---------------------------------------------------------------------------

def measure_bands(sample: dict, checks: pd.DataFrame, costs: pd.DataFrame, halves: np.ndarray, run: dict,
                  settings: MappingSettings) -> dict[str, pd.DataFrame]:
    """
    Every band on the sample, its cost on all texts, the steps down of the floor, and the choice rule's picks.

    "bands_rates" has the 95% ranges of the narrowest band and of the method's.
    """
    tried = band_choice.try_bands(sample, checks, settings)
    prices = band_choice.checker_prices(costs, checks)
    totals = np.stack([band["counts"].sum(axis=0) for band in tried.values()])
    bands = pd.concat([pd.DataFrame(list(tried), columns=["floor", "top"]),
                       rule_search.summary(totals, halves.shape[1], settings)], axis=1)
    full_costs = [band_choice.full_run_costs(run["scores"], run["nodes"], top, prices, settings).assign(top=top)
                  for top in band_choice.TOPS]
    bands = bands.merge(pd.concat(full_costs)[["floor", "top", "usd"]], on=["floor", "top"])

    suggested = band_choice.suggest_band(sample, tried, halves, settings)
    pick = pd.DataFrame([{"floor": suggested["band"][0], "top": suggested["band"][1], "meets_bar": suggested["meets_bar"]}])
    everything = replace(settings, check_band=(min(band_choice.FLOORS), band_choice.CHECK_ALL))
    yes, top = checker_yes(sample, checks, everything), settings.check_band[1]         # the method's top
    versions = {name: to_orgs(three_zone_rule(sample, yes, replace(settings, check_band=band)), sample)
                for name, band in ((NARROWEST, (max(band_choice.FLOORS), top)), (METHOD, settings.check_band))}
    return {"bands": bands, "bands_rates": rates_by_level(versions, sample),
            "bands_steps": band_choice.floor_steps(tried, top, prices), "bands_picks": suggested["picks"], "bands_suggested": pick}


# ---------------------------------------------------------------------------
# Decision 4: a check on another level
# ---------------------------------------------------------------------------

def measure_levels(sample: dict, matched: np.ndarray, settings: MappingSettings) -> dict[str, pd.DataFrame]:
    """
    What a perfect check, reading the same band, could still fix at each level.

    Returns:
        One table, "levels": level, right (matches the labeller calls right), found, missed_in_band (missed, but a text
        the labeller said yes to scores in the band), matched, wrong, and wrong_in_band (no text scores above the band, so a
        check could remove it).
    """
    low, high = settings.check_band
    scores, orgs, labelled = sample["S"], to_orgs(matched, sample), sample["labelled"]
    right_text_in_band = to_orgs(sample["labelled_texts"] & (scores >= low) & (scores < high), sample)
    above_band = to_orgs(scores >= high, sample)
    rows = []
    for level, columns in sample["columns"].items():
        m, y = orgs[:, columns], labelled[:, columns]
        rows.append({"level": level, "right": int(y.sum()), "found": int((m & y).sum()),
                     "missed_in_band": int((y & ~m & right_text_in_band[:, columns]).sum()), "matched": int(m.sum()),
                     "wrong": int((m & ~y).sum()), "wrong_in_band": int((m & ~y & ~above_band[:, columns]).sum())})
    return {"levels": pd.DataFrame(rows)}


def brought_by_children(matched: np.ndarray, d: dict, level: str, settings: MappingSettings) -> np.ndarray:
    """The entries of ``level`` that a matched entry under them brings, whatever Jev or a check says (texts x entries)."""
    below = matched.copy()
    # keep only the levels under this one, then add their parents
    for upper in settings.levels[: settings.levels.index(level) + 1]:
        below[:, d["columns"][upper]] = False
    return add_parents(below, d, settings)


def level_check(sample: dict, matched: np.ndarray, trial: dict, run: dict,
                settings: MappingSettings) -> dict[str, pd.DataFrame]:
    """
    Measure a check on a level that the method doesn't check, against the method, a free change of cutoff and no check at all.

    With the check, an entry of the level matches a text if a matched entry under it brings it, if Jev scores it at the top
    of the check's band or higher, or if it is in the band and the checker said yes.

    Parameters:
        sample: The labelled organizations.
        matched: The method's matches per text on them.
        trial: name, level, answers (the file with the check's answers), band, and free_cutoff (the Jev score to accept
            from in the free alternative).
        run: From load_full_run, for the cost on all texts.
        settings: The taxonomy's settings.

    Returns:
        "<name>_rates" (measures.rates_by_level); "<name>_facts", one row; and "<name>_curve", one row per free cutoff and per
        score the check could read from: option (FREE_CUTOFF or WITH_CHECK), start, precision, recall, wrong.
    """
    level, (low, high), columns = trial["level"], trial["band"], sample["columns"][trial["level"]]
    answers = pd.read_parquet(trial["answers"])
    rows, entries = matrix_positions(answers, sample["units"], sample["nodes"])
    listed, yes = np.zeros_like(matched), np.zeros_like(matched)
    listed[rows, entries] = True
    yes[rows, entries] = (answers["answer"] == "yes").to_numpy()

    scores, brought = sample["S"], brought_by_children(matched, sample, level, settings)
    in_band = (scores >= low) & (scores < high)
    unread = in_band & ~brought & ~listed
    if unread[:, columns].any():
        raise ValueError(f"The check of {trial['name']} never read {int(unread[:, columns].sum())} {level}s in its band")

    def with_level(accepted: np.ndarray) -> np.ndarray:
        """The method's matches per organization, with this level's own matches replaced."""
        changed = matched.copy()
        changed[:, columns] = (brought | accepted)[:, columns]
        return to_orgs(add_parents(changed, sample, settings), sample)

    # the method comes first: every other version's change is measured from it
    versions = {METHOD: to_orgs(matched, sample), JEV_ALONE: to_orgs(plain_cutoff_rule(sample, settings), sample),
                FREE_CUTOFF: with_level(scores >= trial["free_cutoff"]),
                WITH_CHECK: with_level((scores >= high) | (in_band & yes))}
    n_orgs = len(sample["orgs"])
    summary = pd.concat([rule_search.summary(rule_search.match_counts(m, sample).sum(axis=0)[None], n_orgs, settings)
                         .assign(version=version) for version, m in versions.items()]).set_index("version")

    # every free cutoff, and the check reading from each floor its answers cover
    options = [(FREE_CUTOFF, start, scores >= start) for start in sorted({*FREE_CUTOFFS, trial["free_cutoff"]})]
    options += [(WITH_CHECK, start, (scores >= high) | ((scores >= start) & in_band & yes))
                for start in sorted({low, *(floor for floor in band_choice.FLOORS if floor > low)})]
    curve, free_changes = [], []
    for option, start, accepted in options:
        m = with_level(accepted)
        row = rule_search.summary(rule_search.match_counts(m, sample).sum(axis=0)[None], n_orgs, settings).iloc[0]
        curve.append({"option": option, "start": start, "precision": row[f"{level} precision"], "recall": row[f"{level} recall"],
                      "wrong": int((m & ~sample["labelled"])[:, columns].sum())})
        if option == FREE_CUTOFF:
            free_changes.append(row - summary.loc[METHOD])

    # matches the method keeps although the checker rejected the entry under them: Jev alone matched that entry, which
    # brought this one, and Jev's own score for this one is under every cutoff
    kept = np.zeros_like(matched)
    kept[:, columns] = (matched & ~brought & (scores < settings.fallback_cutoff))[:, columns]
    without_kept = to_orgs(matched & ~kept, sample)
    kept_orgs = (versions[METHOD] & ~without_kept)[:, columns]
    no_kept = rule_search.summary(rule_search.match_counts(without_kept, sample).sum(axis=0)[None], n_orgs, settings).iloc[0]

    # which matches the check removes and adds, and how many of them are right
    now, checked, right = (m[:, columns] for m in (versions[METHOD], versions[WITH_CHECK], sample["labelled"]))
    costs = read_costs(trial["answers"])
    facts = {"level": level, "low": low, "high": high, "free_cutoff": trial["free_cutoff"], "n_orgs": n_orgs,
             "calls": answers[UNIT_ID].nunique(), "usd": costs["cost_usd"].sum(),
             "wrong_now": int((now & ~right).sum()), "wrong_with": int((checked & ~right).sum()),
             "removed": int((now & ~checked).sum()), "removed_right": int((now & ~checked & right).sum()),
             "added": int((checked & ~now).sum()), "added_right": int((checked & ~now & right).sum()),
             "kept": int(kept_orgs.sum()), "kept_right": int((kept_orgs & right).sum()),
             "no_kept_precision": no_kept[f"{level} precision"], "no_kept_recall": no_kept[f"{level} recall"],
             "check_meets_bar": rule_search.meets_bar(summary.loc[WITH_CHECK] - summary.loc[METHOD], settings, level),
             "free_meets_bar": any(rule_search.meets_bar(change, settings, level) for change in free_changes)}

    # the same check on every text of the run
    if "d" in run:
        d, prices = run["d"], band_choice.checker_prices(costs, answers)
        to_read = (d["S"] >= low) & (d["S"] < high) & ~brought_by_children(run["matched"], d, level, settings)
        to_read = to_read[:, d["columns"][level]]
        facts["full_run_usd"] = prices[0] * to_read.any(axis=1).sum() + prices[1] * to_read.sum()
    return {f"{trial['name']}_rates": rates_by_level(versions, sample), f"{trial['name']}_facts": pd.DataFrame([facts]),
            f"{trial['name']}_curve": pd.DataFrame(curve)}


# ---------------------------------------------------------------------------
# Decision 3: which lines of work count
# ---------------------------------------------------------------------------

def core_lines_first(matched: np.ndarray, d: dict, kind: pd.Series) -> np.ndarray:
    """Each organization's matches from its core lines and description only, or the next kind of line if those have none."""
    order = kind.map(LINE_ORDER).to_numpy()
    org = np.repeat(np.arange(len(d["orgs"])), np.diff([*d["starts"], len(order)]))
    has_match = matched.any(axis=1)
    first = np.full(len(d["orgs"]), max(LINE_ORDER.values()))
    np.minimum.at(first, org[has_match], order[has_match])
    return matched & (order <= first[org])[:, None]


def line_versions(matched: np.ndarray, d: dict) -> dict[str, np.ndarray]:
    """Matches per organization when every line of work counts, core lines come first, or minor lines are left out."""
    units = d["units"]
    kind = units["prominence"].where(units["unit_kind"] != "description", "description")
    if not kind.isin(LINE_ORDER).all():
        raise ValueError(f"Lines of work need a prominence in {list(LINE_ORDER)}; found {kind.unique()}")
    not_minor = (kind != "minor").to_numpy()[:, None]
    return {METHOD: to_orgs(matched, d), CORE_FIRST: to_orgs(core_lines_first(matched, d, kind), d),
            NO_MINOR: to_orgs(matched & not_minor, d)}


def measure_lines(sample: dict, matched: np.ndarray, run: dict, settings: MappingSettings) -> dict[str, pd.DataFrame]:
    """
    Each way to count lines of work: accuracy on the sample, and coverage on all organizations.

    Returns:
        "lines_rates" (measures.rates_by_level) and "lines", one row per version: dropped and dropped_right (checked-level
        matches it loses on the sample) and, once the run is finished, on all organizations: matched and reaching
        (organizations with a match, and with a checked-level one, in %), funding (of those reaching, in %), n_matches.
    """
    versions, checked = line_versions(matched, sample), settings.checked_level
    columns, right = sample["columns"][checked], sample["labelled"]
    everywhere = line_versions(run["matched"], run["d"]) if "d" in run else {}
    rows = []
    for version, m in versions.items():
        dropped = (versions[METHOD] & ~m)[:, columns]
        row = {"version": version, "dropped": int(dropped.sum()), "dropped_right": int((dropped & right[:, columns]).sum())}
        if everywhere:
            all_orgs = everywhere[version]
            of_level = all_orgs[:, run["d"]["columns"][checked]]
            reaches = of_level.any(axis=1)
            row |= {"matched": 100 * all_orgs.any(axis=1).sum() / run["n_orgs"],
                    "reaching": 100 * reaches.sum() / run["n_orgs"],
                    "funding": 100 * run["funding"][reaches].sum() / run["all_funding"], "n_matches": int(of_level.sum()),
                    "n_orgs": run["n_orgs"]}
        rows.append(row)
    return {"lines": pd.DataFrame(rows), "lines_rates": rates_by_level(versions, sample)}


# ---------------------------------------------------------------------------
# All parts
# ---------------------------------------------------------------------------

def measure_tuning(folder: Path, sources: dict, settings: MappingSettings, again: list[str] | None = None) -> Path:
    """
    Measure every part that is not saved yet, and save it in ``folder``/tuning.

    Parameters:
        folder: The run's folder.
        sources: Where the stored answers are:
            labels: the labelled sample's folders (from labeller.py);
            checks: the checker's answers on every entry of the labeller's list, with usage.parquet and run.json beside it;
            level_checks (optional): trials of a check on another level, see ``level_check``. Each can name its own labels
                and checks (a file, or "full run" for the run's own answers); else it uses the two above.
        settings: The taxonomy's settings; ``check_band`` is the adopted band.
        again: Parts to measure again: "method", "rules", "bands", "levels", "lines", or a level check's name.

    Returns:
        The folder with the saved tables.
    """
    out = Path(folder) / TUNING_FOLDER
    trials = {trial["name"]: trial for trial in sources.get("level_checks", [])}
    # each part, and a table that shows it is saved
    saved_as = {"method": SAMPLE_TABLE, "rules": "rules", "bands": "bands_rates", "levels": "levels", "lines": "lines",
                **{name: f"{name}_curve" for name in trials}}
    unknown = set(again or []) - set(saved_as)
    if unknown:
        raise ValueError(f"No such part: {unknown}. Choose from {list(saved_as)}")
    to_do = [part for part, table in saved_as.items() if part in (again or []) or not (out / f"{table}.parquet").exists()]
    if not to_do:
        return out

    run = load_full_run(folder, settings)
    everything = replace(settings, check_band=(min(band_choice.FLOORS), band_choice.CHECK_ALL))

    def sample_and_matches(label_folders: list, checks: pd.DataFrame, read_band: MappingSettings) -> tuple[dict, np.ndarray]:
        """A labelled sample and the method's matches per text on it."""
        sample = load_sample(label_folders, run["nodes"], settings)
        checks = checks[checks[UNIT_ID].isin(set(sample["units"][UNIT_ID]))]
        return sample, three_zone_rule(sample, checker_yes(sample, checks, read_band), settings)

    checks = pd.read_parquet(sources["checks"])
    sample, matched = sample_and_matches(sources["labels"], checks, everything)
    halves = rule_search.random_halves(len(sample["orgs"]))
    out.mkdir(exist_ok=True)
    for part in to_do:
        print(f"Measuring {part}", flush=True)
        if part == "method":
            tables = measure_method(sample, matched, sources, settings)
        elif part == "rules":
            tables = measure_rules(sample, halves, settings)
        elif part == "bands":
            tables = measure_bands(sample, checks, read_costs(sources["checks"]), halves, run, settings)
        elif part == "levels":
            tables = measure_levels(sample, matched, settings)
        elif part == "lines":
            tables = measure_lines(sample, matched, run, settings)
        else:
            trial, here = trials[part], (sample, matched)
            if "labels" in trial:
                own_checks = run["checks"] if trial["checks"] == "full run" else pd.read_parquet(trial["checks"])
                here = sample_and_matches(trial["labels"], own_checks, settings)
            tables = level_check(*here, trial, run, settings)
        for name, table in tables.items():
            table.to_parquet(out / f"{name}.parquet", index=False)
    return out


def read_tuning(folder: Path) -> dict[str, pd.DataFrame]:
    """The saved tables of a run's tuning, by name."""
    files = sorted((Path(folder) / TUNING_FOLDER).glob("*.parquet"))
    return {file.stem: pd.read_parquet(file) for file in files}
