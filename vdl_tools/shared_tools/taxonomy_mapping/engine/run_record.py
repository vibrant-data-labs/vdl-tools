"""
The record of one run, and reading an earlier run
=================================================

Each run has its own folder, with its inputs, scores, answers and export. ``run.json`` is written last,
so a folder without one holds an unfinished run. It says which method made the numbers, where the
answers came from, what they cost, and which run came before.

- ``method_record``      everything that can change a mapping's result, to compare two runs.
- ``read_previous_run``  what an update run reuses from the run before it.
- ``record_earlier_run`` writes the record of a run made before this module existed.

No paid calls.
"""

import json
from datetime import date
from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.band_checker import (
    build_requests,
    checker_fingerprint,
    fingerprint,
    listed_entries,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.jev_scoring import deep_question_sets
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings
from vdl_tools.shared_tools.taxonomy_mapping.engine.taxonomy import add_question_text, build_question_sets

RECORD_FILE = "run.json"
QUESTIONS_FILE = "question_sets.json"

# A run's tables. run.json repeats this list, because an earlier run can have them elsewhere in its folder.
# A name with a * stands for several files that together make the table.
TABLE_FILES = {
    "nodes": "nodes.parquet",                        # the entries of the three levels
    "deepest_entries": "deepest_entries.parquet",
    "orgs": "orgs.parquet",
    "units": "units.parquet",                        # the texts
    "scores": "scores.parquet",                      # Jev's full pass
    "deepest_scores": "deepest_scores.parquet",      # Jev's deep pass
    "checks": "checks.parquet",                      # the checker's answers
    "checker_requests": "checker_requests.parquet",  # each checker request's fingerprint
}


# ---------------------------------------------------------------------------
# The method
# ---------------------------------------------------------------------------

def table_fingerprint(table: pd.DataFrame) -> str:
    """A short code for a table's contents."""
    return fingerprint(table.to_csv(index=False))


def method_record(taxonomy_file: Path | str, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                  question_sets: dict[str, dict[str, dict]], settings: MappingSettings) -> dict:
    """Everything that can change the result for the same texts. Two runs with the same method compare as equal."""
    return {
        "taxonomy_file": Path(taxonomy_file).name,
        "taxonomy_fingerprint": table_fingerprint(nodes),
        "deepest_entries_fingerprint": table_fingerprint(deepest_entries),    # includes their questions
        "question_version": settings.question_version,
        "questions_fingerprint": fingerprint(json.dumps(question_sets, sort_keys=True)),
        "children_in_question": dict(settings.children_in_question),
        "deep_pass_from": settings.deep_pass_from,
        "checker_version": settings.checker_version,
        "checker_model": settings.checker_model,
        "checker_effort": settings.checker_effort,
        "checker_fingerprint": checker_fingerprint(nodes, settings),
        "check_band": list(settings.check_band),
        "main_cutoff": settings.main_cutoff,
        "fallback_cutoff": settings.fallback_cutoff,
        "child_cutoff": settings.child_cutoff,
        "deepest_cutoff": settings.deepest_cutoff,
        "stopped_line_cutoff": settings.stopped_line_cutoff,
        "text_counts": dict(settings.text_counts),
    }


def stop_if_method_changed(previous: dict, method: dict) -> None:
    """Stop an update run whose method differs from the previous run's, naming what differs."""
    changed = [name for name in {**previous, **method} if previous.get(name) != method.get(name)]
    if changed:
        lines = [f"  {name}: {previous.get(name)} before, {method.get(name)} now" for name in changed]
        raise ValueError("An update run keeps the previous run's method, but this has changed:\n" + "\n".join(lines))


# ---------------------------------------------------------------------------
# Reading an earlier run
# ---------------------------------------------------------------------------

def read_table(folder: Path, file_name: str, columns: list[str] | None = None) -> pd.DataFrame:
    """Read one of a run's tables; a file name with a * reads every such file, in name order."""
    files = sorted(Path(folder).glob(file_name))
    if not files:
        raise FileNotFoundError(f"No {file_name} in {folder}")
    return pd.concat([pd.read_parquet(file, columns=columns) for file in files], ignore_index=True)


def read_record(folder: Path) -> dict:
    """A finished run's record; stops if the folder has none."""
    file = Path(folder) / RECORD_FILE
    if not file.exists():
        raise FileNotFoundError(f"{folder} has no {RECORD_FILE}: the run was not finished, or it is older than run "
                                "records (record_earlier_run writes one)")
    return json.loads(file.read_text())


def read_previous_run(folder: Path, settings: MappingSettings) -> dict:
    """
    What an update run reuses from the run before it.

    Returns:
        dict with "record", "uids" (its organizations), "uids_with_lines" (those with lines of work), "unit_ids"
        (its texts), and what each paid step takes as its ``previous``: "full_pass", "checker" and "deep_pass".
    """
    folder = Path(folder)
    record = read_record(folder)
    files = record["files"]
    units = read_table(folder, files["units"], [UNIT_ID, "uid", "unit_kind", "state"])
    requests = read_table(folder, files["checker_requests"])
    deep_questions = deep_question_sets(read_table(folder, files["nodes"]),
                                        read_table(folder, files["deepest_entries"]), settings)
    return {
        "record": record,
        "uids": set(read_table(folder, files["orgs"], ["uid"])["uid"]),
        "uids_with_lines": set(units.loc[units["unit_kind"] == "line of work", "uid"]),
        "unit_ids": set(units[UNIT_ID]),
        "full_pass": {"units": units, "scores": read_table(folder, files["scores"]),
                      "question_sets": json.loads((folder / QUESTIONS_FILE).read_text())},
        "checker": {"checks": read_table(folder, files["checks"]), "checker": record["method"]["checker_fingerprint"],
                    "requests": dict(zip(requests[UNIT_ID], requests["request"]))},
        "deep_pass": {"units": units, "question_sets": deep_questions,
                      "scores": read_table(folder, files["deepest_scores"])},
    }


# ---------------------------------------------------------------------------
# A run made before there were records
# ---------------------------------------------------------------------------

def requests_table(requests: dict[str, str]) -> pd.DataFrame:
    """Checker request fingerprints as a table: activity_id, request."""
    return pd.DataFrame({UNIT_ID: list(requests), "request": list(requests.values())})


def record_earlier_run(folder: Path, files: dict[str, str], question_sets: dict[str, dict[str, dict]],
                       taxonomy_file: Path | str, settings: MappingSettings, run_name: str, run_date: str,
                       extraction: str, label_runs: dict | None = None, steps: dict | None = None) -> dict:
    """
    Write the record of a run made before this module existed, so an update run can start from it.

    Writes run.json, question_sets.json and checker_requests.parquet, and changes no other file. Stops if
    the settings don't reproduce the stored questions, or the pairs the checker read. The checker's
    instructions, model and effort can't be checked from the files: they are taken from the settings.

    Parameters:
        folder: The run's folder.
        files: Where each table of TABLE_FILES is, inside the folder (all but checker_requests).
        question_sets: The questions the run asked Jev, as it stored them, as {request group: {node_id: question}}.
        taxonomy_file: The workbook the run used.
        settings: The settings the run was made with.
        run_name, run_date, extraction: As the run knew them.
        label_runs: The labelled samples its reports read. "test": {"labels_folder": the labeller's answers,
            "measured_on": the folder of the run they were compared with}. Optional "working": {"checks": the
            checker's answers on the working sample}. An update run copies them.
        steps: What each paid step cost, if known: step -> {"spent_usd", "answers_from"}, as in a run's own record.
    """
    folder = Path(folder)
    for name in (RECORD_FILE, QUESTIONS_FILE, TABLE_FILES["checker_requests"]):
        if (folder / name).exists():
            raise FileExistsError(f"{folder / name} exists already")
    nodes = read_table(folder, files["nodes"])
    deepest_entries = read_table(folder, files["deepest_entries"])
    orgs = read_table(folder, files["orgs"], ["uid"])
    units = read_table(folder, files["units"], [UNIT_ID, "unit_kind", "state"])

    # the settings must give the questions the run asked, and the pairs it sent to the checker
    if build_question_sets(add_question_text(nodes, settings, deepest_entries), settings) != question_sets:
        raise ValueError("These settings don't give the questions this run asked Jev")
    listed = listed_entries(read_table(folder, files["scores"]), nodes, settings)
    checks = read_table(folder, files["checks"], [UNIT_ID, "node_id"])
    same_pairs = listed.merge(checks, on=[UNIT_ID, "node_id"])
    if not len(same_pairs) == len(listed) == len(checks):
        raise ValueError(f"The band gives {len(listed):,} pairs, but the checker read {len(checks):,} "
                         f"({len(same_pairs):,} are the same)")

    requests = build_requests(units, listed, nodes, deepest_entries, settings)
    requests = {unit_id: fingerprint(request) for unit_id, request in requests.items()}
    record = {
        "run": run_name, "run_kind": "before run records", "run_date": run_date,
        "record_added_later": date.today().isoformat(), "previous_run": None, "extraction": extraction,
        "organizations": len(orgs), "texts": len(units), "label_runs": label_runs,
        "method": method_record(taxonomy_file, nodes, deepest_entries, question_sets, settings),
        "files": {**files, "checker_requests": TABLE_FILES["checker_requests"]}, "steps": steps or {},
    }
    requests_table(requests).to_parquet(folder / TABLE_FILES["checker_requests"], index=False)
    (folder / QUESTIONS_FILE).write_text(json.dumps(question_sets, indent=1))
    (folder / RECORD_FILE).write_text(json.dumps(record, indent=2))
    return record
