"""
Two mappings side by side
=========================

- ``compare_with_previous``  an update run against the run before it: what changed, what is new, what is gone.
- ``compare_with_earlier``   another mapping of the same organizations, such as the one a dashboard shows,
                             against this one: accuracy on the test sample, depth and coverage.

``load_run`` reads what the reports need from a finished run. No paid calls. Moved from
oneearth/jev/solutions/quality_report.py.
"""

from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import (
    deepest_level,
    matches_from_paths,
    org_counts,
    precision_recall,
    rates_by_level,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import html_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.quality_headline import day, month
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import read_record, read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

OLD, NEW = "The earlier mapping", "The new mapping"
N_LISTED = 10              # organizations or entries shown in each table of the previous-run comparison


def load_run(folder: Path, settings: MappingSettings) -> dict:
    """
    What the reports read from a finished run.

    Returns:
        dict with folder, record, nodes, columns ({level: column numbers}), orgs, funding (per organization),
        paths and funding_paths (from the export), deepest_entries, and matched (organizations x entries, one row
        per row of orgs).
    """
    folder = Path(folder)
    record = read_record(folder)
    files, export = record["files"], folder / "export"
    nodes = read_table(folder, files["nodes"])
    orgs = pd.read_parquet(export / settings.export_files["orgs"])
    paths = pd.read_parquet(export / settings.export_files["paths"])
    run = {"folder": folder, "record": record, "nodes": nodes, "orgs": orgs, "paths": paths,
           "columns": {level: np.where(nodes["level"] == level)[0] for level in settings.levels},
           "funding": orgs["Funding"].fillna(0).to_numpy(),
           "funding_paths": pd.read_parquet(export / settings.export_files["funding"]),
           "deepest_entries": read_table(folder, files["deepest_entries"])}
    return {**run, "matched": matches_from_paths(paths, run, orgs["uid"].tolist(), settings)}


def share_reaching(run: dict, matched: np.ndarray, settings: MappingSettings) -> float:
    """The percent of organizations with a match at the checked level."""
    return 100 * matched[:, run["columns"][settings.checked_level]].any(1).mean()


def entries_reached(run: dict, matched: np.ndarray, at_least: int, settings: MappingSettings) -> int:
    """How many checked-level entries have at least this many organizations."""
    return int((matched[:, run["columns"][settings.checked_level]].sum(0) >= at_least).sum())


# ---------------------------------------------------------------------------
# The run before this one
# ---------------------------------------------------------------------------

def compare_with_previous(run: dict, settings: MappingSettings) -> dict:
    """
    An update run against the previous one. Organizations in both, new ones, and ones missing from this data are
    counted apart, so a missing organization never reads as one that lost its match.

    Returns:
        dict with label (what the page calls the previous run), bars (for quality_headline.coverage_charts, on the
        organizations in both runs), n_both, n_changed, n_new, n_missing, reaching and entries_with_10 (of the
        previous run), sentences (what changed) and detail (the tables).
    """
    previous = load_run(run["record"]["previous_run"], settings)
    if previous["nodes"]["node_id"].tolist() != run["nodes"]["node_id"].tolist():
        raise ValueError("The previous run has other taxonomy entries, so its matches can't be compared")
    checked, checked_columns = settings.checked_level, run["columns"][settings.checked_level]

    # which organizations are in both runs, only here, only there
    uids, old_uids = pd.Index(run["orgs"]["uid"]), pd.Index(previous["orgs"]["uid"])
    is_new, is_missing = ~uids.isin(old_uids), ~old_uids.isin(uids)
    place = old_uids.get_indexer(uids[~is_new])             # the previous run's row of each organization in both
    now, before = run["matched"][~is_new], previous["matched"][place]
    funding, old_funding = run["funding"][~is_new], previous["funding"][place]

    # how deep the organizations in both runs get, and the new ones
    bars = [("Previous run", deepest_level(before, run, settings), old_funding),
            ("This run", deepest_level(now, run, settings), funding)]
    if is_new.any():
        bars.append((f"New ones ({is_new.sum():,})", deepest_level(run["matched"][is_new], run, settings),
                     run["funding"][is_new]))

    # the organizations whose entries changed, at any level
    gained, lost = now & ~before, before & ~now
    changed = np.where(gained.any(1) | lost.any(1))[0]
    names = run["nodes"]["name"].to_numpy()
    changed_orgs = pd.DataFrame({
        "Organization": run["orgs"].loc[~is_new, "Organization"].to_numpy()[changed],
        "funding ($M)": funding[changed] / 1e6,
        "entries gained": ["; ".join(names[gained[i]]) for i in changed],
        "entries lost": ["; ".join(names[lost[i]]) for i in changed]})

    # the checked-level entries whose number of organizations moved most
    totals = pd.DataFrame({checked: names[checked_columns],
                           "previous run": previous["matched"][:, checked_columns].sum(0),
                           "gained": gained[:, checked_columns].sum(0), "lost": lost[:, checked_columns].sum(0),
                           "from new organizations": run["matched"][is_new][:, checked_columns].sum(0),
                           "missing from this data": previous["matched"][is_missing][:, checked_columns].sum(0),
                           "this run": run["matched"][:, checked_columns].sum(0)})
    moved = (totals["this run"] - totals["previous run"]).abs()
    totals = totals[moved > 0].loc[moved[moved > 0].sort_values(ascending=False).index]
    missing = pd.DataFrame({"Organization": previous["orgs"].loc[is_missing, "Organization"].to_numpy(),
                            "funding ($M)": previous["funding"][is_missing] / 1e6,
                            "its mapping in the previous run": deepest_level(previous["matched"][is_missing], run, settings)})

    sentences = [
        f"<b>In both runs:</b> {len(now):,} organizations. " + (
            f"{len(changed):,} have different entries; {gained.any(1).sum():,} gained one and "
            f"{lost.any(1).sum():,} lost one." if len(changed) else "Nothing changed for them.")]
    if is_new.any():
        new = run["matched"][is_new]
        sentences.append(f"<b>New:</b> {is_new.sum():,}. {100 * new.any(1).mean():.0f}% have a match and "
                         f"{share_reaching(run, new, settings):.0f}% reach a {checked}.")
    if is_missing.any():
        sentences.append(f"<b>Missing from this run's data:</b> {is_missing.sum():,} organizations of the previous run "
                         f"(${previous['funding'][is_missing].sum() / 1e9:,.1f}B of funding). They are not counted as "
                         "unmatched, but they make every total smaller.")
    detail = [
        *largest_first("Organizations whose entries changed", changed_orgs),
        *([f"<h3>{checked}s whose number of organizations changed</h3>",
           f"<p>{len(totals):,} of {len(checked_columns)}, the largest change first"
           + (f"; {N_LISTED} shown" if len(totals) > N_LISTED else "") + ".</p>", html_table(totals.head(N_LISTED))]
          if len(totals) else []),
        *largest_first("Organizations missing from this run's data", missing)]
    return {"label": "Previous run", "bars": bars, "n_both": len(now), "n_changed": len(changed),
            "n_new": int(is_new.sum()), "n_missing": int(is_missing.sum()),
            "reaching": share_reaching(run, previous["matched"], settings),
            "entries_with_10": entries_reached(run, previous["matched"], 10, settings),
            "sentences": sentences, "detail": detail}


def largest_first(heading: str, table: pd.DataFrame) -> list[str]:
    """A heading and the organizations with the most funding; nothing for an empty table."""
    if table.empty:
        return []
    shown = table.sort_values("funding ($M)", ascending=False).head(N_LISTED)
    shown["funding ($M)"] = shown["funding ($M)"].map("{:,.0f}".format)
    more = f", the {N_LISTED} with the most funding" if len(table) > N_LISTED else ", largest funding first"
    return [f"<h3>{heading}</h3>", f"<p>{len(table):,} organizations{more}.</p>", html_table(shown)]


# ---------------------------------------------------------------------------
# Another mapping of the same organizations
# ---------------------------------------------------------------------------

def matches_from_names(rows: pd.DataFrame, run: dict, uids: list[str],
                       settings: MappingSettings) -> tuple[np.ndarray, pd.DataFrame]:
    """
    Matches (organizations x entries, with parents) from a table of uid, level and name.

    Also returns the rows whose name is no entry of this taxonomy; they are left out.
    """
    nodes = run["nodes"]
    names = nodes["name"].astype(str).str.rstrip("*").str.strip()
    if pd.DataFrame({"level": nodes["level"], "name": names}).duplicated().any():
        raise ValueError("Two entries of a level have the same name, so names alone can't tell which one is meant")
    column_of = {key: i for i, key in enumerate(zip(nodes["level"], names))}
    row_of = {uid: i for i, uid in enumerate(uids)}

    rows = rows[rows["uid"].isin(row_of) & rows["level"].isin(settings.levels)]
    column = pd.Series([column_of.get(key) for key in zip(rows["level"], rows["name"])], index=rows.index, dtype=float)
    known = column.notna()
    matched = np.zeros((len(uids), len(nodes)), dtype=bool)
    matched[rows.loc[known, "uid"].map(row_of).to_numpy(), column[known].astype(int).to_numpy()] = True

    # every entry brings its parent, from the bottom level up
    paths = [tuple(name for name in path if isinstance(name, str)) for path in nodes[settings.levels].to_numpy()]
    path_column = {path: i for i, path in enumerate(paths)}
    for level in reversed(settings.levels[1:]):
        for i in run["columns"][level]:
            matched[:, path_column[paths[i][:-1]]] |= matched[:, i]
    return matched, rows[~known]


def compare_with_earlier(test: dict, run: dict, earlier: dict, settings: MappingSettings) -> dict:
    """
    An earlier mapping against this one: accuracy on the same test organizations and labels, depth and coverage.

    Parameters:
        test: From measures.load_test_sample.
        run: From load_run.
        earlier: What the project says about the earlier mapping:
            "short": what a sentence calls it, e.g. "the dashboard"; "date": when it was made, e.g. "2026-10-24";
            "matches": DataFrame with uid, level and name, in this taxonomy's words, the deepest level included;
            "text_note": which text each mapping read, one sentence;
            "about": how each mapping was made; "renamed": which names were changed to match;
            "dropped_note": why its other names have no entry here; "wording_note": what the labels favor.
        settings: The taxonomy's settings.

    Returns:
        dict with old_time and new_time (how the page tells them apart), label, old_name, new_name, rates (from
        measures.rates_by_level, versions OLD and NEW), bars (for quality_headline.coverage_charts), reaching and
        entries_with_10 (of the earlier mapping), description_recall ({version: percent}) and notes (what differs
        between the two besides quality).
    """
    # by month, or by the whole date when the months are the same
    old_date, new_date = earlier["date"], run["record"]["run_date"]
    old_time, new_time = month(old_date), month(new_date)
    if old_time == new_time:
        old_time, new_time = day(old_date), day(new_date)
    name = earlier["short"].removeprefix("the ")

    old_test, _ = matches_from_names(earlier["matches"], run, test["orgs"], settings)
    versions = {OLD: old_test, NEW: test["matched"]}
    old_all, dropped = matches_from_names(earlier["matches"], run, run["orgs"]["uid"].tolist(), settings)
    notes, description_recall = differences(test, run, earlier, versions, old_all, dropped, settings)
    return {"old_time": old_time, "new_time": new_time, "label": f"{old_time} {name}",
            "old_name": f"{name[0].upper()}{name[1:]}, mapped {day(old_date)}", "new_name": f"New mapping, {day(new_date)}",
            "rates": rates_by_level(versions, test),
            "bars": [(old_time, deepest_level(old_all, run, settings), run["funding"]),
                     (new_time, deepest_level(run["matched"], run, settings), run["funding"])],
            "reaching": share_reaching(run, old_all, settings),
            "entries_with_10": entries_reached(run, old_all, 10, settings),
            "description_recall": description_recall, "notes": notes}


def differences(test: dict, run: dict, earlier: dict, versions: dict[str, np.ndarray], old_all: np.ndarray,
                dropped: pd.DataFrame, settings: MappingSettings) -> tuple[list[str], dict[str, float]]:
    """What besides quality could explain the gap: names dropped, the text each mapping read, how many it assigns.
    Also returns each version's recall on what the organizations' own descriptions say."""
    short, deepest = earlier["short"], settings.deepest_level
    top, checked = settings.top_level, settings.checked_level
    columns = test["columns"][checked]

    # names with no entry here, and the organizations the earlier mapping matched only to those
    counts = dropped.groupby("level").size()
    examples = dropped.groupby("level")["name"].agg(lambda names: ", ".join(names.value_counts().index[:3]))
    dropped_text = "; ".join(f"{counts[level]:,} at the {level} level ({examples[level]}, …)"
                             for level in settings.levels if level in counts)
    uids = run["orgs"]["uid"].to_numpy()
    n_only_dropped = len(set(dropped["uid"]) - set(uids[old_all.any(1)]))

    # accuracy without the test organizations under a top-level entry that has no counterpart here
    top_dropped = dropped[dropped["level"] == top]
    top_names = " and ".join(sorted(top_dropped["name"].unique()))
    kept = ~np.isin(test["orgs"], top_dropped["uid"].unique())
    without = {v: precision_recall(org_counts(m, test["labelled"], columns)[kept].sum(0)) for v, m in versions.items()}

    # recall on what the labeller found in the organizations' own descriptions
    org_labels = pd.read_parquet(test["labels_folder"] / "org_labels.parquet")
    org_labels = org_labels[(org_labels["answer"] == "yes") & org_labels["yes_description"]]
    row_of = {uid: i for i, uid in enumerate(test["orgs"])}
    column_of = {node: i for i, node in enumerate(test["nodes"]["node_id"])}
    from_description = np.zeros_like(test["labelled"])
    from_description[org_labels["uid"].map(row_of).to_numpy(), org_labels["node_id"].map(column_of).to_numpy()] = True
    description_recall = {v: precision_recall(org_counts(m, from_description, columns).sum(0))[1] for v, m in versions.items()}

    def per_organization(matched):
        """Checked-level entries per test organization, among those with any."""
        n = matched[:, columns].sum(1)
        return n[n > 0].mean()

    # the deepest level isn't in the matrices
    deep_rows = earlier["matches"][earlier["matches"]["level"] == deepest]
    old_deep = len(set(deep_rows["uid"]) & set(uids))
    new_deep = run["paths"].loc[run["paths"][deepest].notna(), "id"].nunique()

    notes = [earlier["about"]]
    if dropped_text:
        notes.append(f"<b>Names put in this taxonomy's words.</b> {earlier['renamed']} "
                     f"{short.removeprefix('the ').capitalize()} matches with no entry here are dropped: "
                     f"{dropped_text}. {earlier['dropped_note']} {n_only_dropped:,} organizations matched on {short} "
                     "only through dropped entries, and count as no match here.")
    if top_names:
        notes.append(f"<b>Is the gap only {top_names}?</b> Leaving out the {int((~kept).sum())} test organizations {short} "
                     f"puts under {top_names}: {checked} precision {without[OLD][0]:.1f}% → {without[NEW][0]:.1f}%, "
                     f"recall {without[OLD][1]:.1f}% → {without[NEW][1]:.1f}%.")
    notes += [
        "<b>Is the gap only the text read?</b> The labeller read the same texts as the new mapping, including lines "
        f"of work {short} never saw. Counting only what the labeller said yes to on the organization's own "
        f"description, {checked} recall is {description_recall[OLD]:.1f}% on {short} and "
        f"{description_recall[NEW]:.1f}% in the new mapping (precision isn't comparable on that reference, so it "
        "isn't shown).",
        f"<b>How many {checked}s each gives an organization:</b> {per_organization(versions[OLD]):.2f} on {short}, "
        f"{per_organization(versions[NEW]):.2f} in the new mapping, {per_organization(test['labelled']):.2f} by the "
        "labeller (test organizations with at least one).",
        f"<b>Below the {checked}s:</b> {100 * old_deep / len(uids):.1f}% of all organizations reach a {deepest} on "
        f"{short}, {100 * new_deep / len(uids):.1f}% in the new mapping.",
        earlier["wording_note"]]
    return notes, description_recall
