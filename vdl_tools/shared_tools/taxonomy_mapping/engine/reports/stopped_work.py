"""
Work that stops above the checked level
=======================================

A text "stops" when it matches an entry of the middle level (a Sub-Pillar, a Cluster) but none of the checked
level's entries (Solutions) under it. Report 4 and the topics it lists both start from these texts.

No paid calls. Moved from oneearth/jev/solutions/improvement_report.py.
"""

from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import read_record, read_table
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

# The checker's answers other than yes. The first is the closest to a yes, and a stop's reason is its closest answer.
ANSWERS_BY_CLOSENESS = ["partly_specific", "partly_general", "partly_adjacent", "no"]


def subject_key(subject: str) -> str:
    """A subject in lower case without its last word's plain plural ("River cleanups" -> "river cleanup"), so the
    same topic counts once. Words ending in -ss, -us, -is or -ies keep their s (grass, species)."""
    words = " ".join(str(subject).lower().split()).split(" ")
    last = words[-1]
    if len(last) > 3 and last.endswith("s") and not last.endswith(("ss", "us", "is", "ies")):
        words[-1] = last[:-1]
    return " ".join(words)


def original_paths(folder: Path, settings: MappingSettings) -> pd.DataFrame:
    """
    Each text's matched paths as the match rule made them, before the export moved stopped texts down.

    Returns:
        One row per (text, path): activity_id, uid and the levels, empty below the path's end.
    """
    top, middle, checked = settings.levels
    paths = pd.read_parquet(Path(folder) / "export" / settings.export_files["text_paths"],
                            columns=[UNIT_ID, "uid", *settings.levels, "folded_from"])
    # "folded_from" is the level a moved text had stopped at, so everything below it goes
    paths.loc[paths["folded_from"] == top, [middle, checked]] = None
    paths.loc[paths["folded_from"] == middle, checked] = None
    # a text moved to several entries, or with several deepest entries, has several rows of one original path
    return paths.drop(columns="folded_from").drop_duplicates([UNIT_ID, *settings.levels]).reset_index(drop=True)


def closest_answers(checks: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    """For each value of ``keys``: the checker's closest answer other than yes, and ``waiting`` = True where one of
    its questions has no answer."""
    answered = checks[checks["answered"] & (checks["answer"] != "yes")]
    closest = (answered.assign(rank=answered["answer"].map(ANSWERS_BY_CLOSENESS.index)).sort_values("rank")
               .drop_duplicates(keys)[keys + ["answer"]])
    waiting = checks.loc[~checks["answered"], keys].drop_duplicates().assign(waiting=True)
    return closest.merge(waiting, on=keys, how="outer")


def find_stops(paths: pd.DataFrame, checks: pd.DataFrame, keys: list[str], settings: MappingSettings) -> pd.DataFrame:
    """
    Where texts (or organizations) match a middle entry but nothing under it.

    Parameters:
        paths: From original_paths.
        checks: From load_stopped_work.
        keys: [UNIT_ID, "uid"] for stops per text, ["uid"] for stops per organization.

    Returns:
        One row per stop: the keys, the top and middle entry, the checker's closest answer on the entries under it
        (NaN: Jev scored none of them high enough to ask), and waiting.
    """
    top, middle, checked = settings.levels
    in_middle = paths[paths[middle].notna()]
    goes_deeper = in_middle.groupby([*keys, top, middle])[checked].apply(lambda names: names.notna().any())
    stops = goes_deeper[~goes_deeper].reset_index()[[*keys, top, middle]]
    # the text's id is enough to find its answers
    on = [keys[0], top, middle]
    stops = stops.merge(closest_answers(checks, on), on=on, how="left")
    stops["waiting"] = stops["waiting"].eq(True)
    return stops


def load_stopped_work(folder: Path, settings: MappingSettings) -> dict:
    """
    What Report 4 and its topics read from a finished run.

    Returns:
        dict with record, units, nodes, paths (original_paths), checks (the checker's answers with each entry's
        levels and the organization), stopped (find_stops per text) and topic_lines (see below).
    """
    folder = Path(folder)
    record = read_record(folder)
    units = read_table(folder, record["files"]["units"])
    nodes = read_table(folder, record["files"]["nodes"])
    checks = read_table(folder, record["files"]["checks"])
    checks = checks.join(nodes.set_index("node_id")[settings.levels], on="node_id")
    checks = checks.merge(units[[UNIT_ID, "uid"]], on=UNIT_ID)
    # these are empty where the checker gave no answer
    checks[["better_id", "missing_entry", "text_quality"]] = checks[["better_id", "missing_entry", "text_quality"]].fillna("")
    paths = original_paths(folder, settings)
    stopped = find_stops(paths, checks, [UNIT_ID, "uid"], settings)

    # The lines of work whose subjects count toward topics: the extraction calls them specific, every question
    # about them has an answer, and the checker doesn't call them too vague.
    lines = stopped.merge(units[[UNIT_ID, "subject", "specificity"]], on=UNIT_ID)
    lines = lines[(lines["specificity"] == "specific") & lines["subject"].notna() & ~lines["waiting"]
                  & (lines["answer"] != "partly_general")].copy()
    lines["subject_key"] = lines["subject"].map(subject_key)
    return {"record": record, "units": units, "nodes": nodes, "paths": paths, "checks": checks, "stopped": stopped,
            "topic_lines": lines}
