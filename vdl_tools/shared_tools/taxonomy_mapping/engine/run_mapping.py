"""
Map organizations onto a taxonomy: the entry point
==================================================

``run_mapping`` takes a table of organizations and gives their mapping and funding split. It runs:

1. the inputs: the organizations' lines of work, from a published activity extraction, and descriptions;
2. Jev's full pass, the band checker and Jev's deep pass (each paid, with a quote and an approved cap);
3. the export and the run record.

Only the **update** run is built: new organizations or new text, same taxonomy, same method. It starts from
the previous run and pays only for what neither that run nor the prompt cache has answered. The other two
run kinds stop with a message until the tuning code is here (phase C).

It does not run the activity extraction. Extract new organizations first, or they have only a description.

A project calls it from a short script of its own, first without ``run=True``: that makes no calls. If
everything is answered already, it finishes the run; otherwise it prints the quotes.
"""

import json
from datetime import date
from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.band_checker import REQUEST_PREFIX, run_checker
from vdl_tools.shared_tools.taxonomy_mapping.engine.export import build_export, write_export
from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID, build_inputs, read_extraction
from vdl_tools.shared_tools.taxonomy_mapping.engine.jev_scoring import deep_pass, deep_pass_parents, full_pass
from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import (
    checker_yes,
    matched_pairs,
    score_matrix,
    three_zone_rule,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.paid_steps import MAX_ERRORS
from vdl_tools.shared_tools.taxonomy_mapping.engine.run_record import (
    QUESTIONS_FILE,
    RECORD_FILE,
    TABLE_FILES,
    method_record,
    read_previous_run,
    requests_table,
    stop_if_method_changed,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings
from vdl_tools.shared_tools.taxonomy_mapping.engine.taxonomy import (
    add_question_text,
    build_question_sets,
    load_deepest,
    load_nodes,
)

RUN_KINDS = ("update", "improve", "first")
PAID_STEPS = ("full_pass", "checker", "deep_pass")
EXPORT_FOLDER = "export"


def stop_if_unfinished(step: str, not_answered: pd.DataFrame) -> None:
    """Stop when requests failed that another try could still answer."""
    n_again = int((not_answered["n_errors"] < MAX_ERRORS).sum())
    if n_again:
        raise RuntimeError(f"{step}: {n_again:,} requests failed. Run again to retry them; answers so far are kept.")


def matched_entries(units: pd.DataFrame, nodes: pd.DataFrame, scores: pd.DataFrame, checks: pd.DataFrame,
                    settings: MappingSettings) -> pd.DataFrame:
    """Each text's matched entries under the adopted rule, one row per (activity_id, node_id)."""
    d = score_matrix(nodes, units, scores[scores["prob"] >= settings.lowest_cutoff], settings)
    return matched_pairs(d, three_zone_rule(d, checker_yes(d, checks, settings), settings))


def step_record(step: str, result: dict, folder: Path) -> dict:
    """One paid step's part of run.json: its quote, cap, spending, and where its answers came from."""
    paid = json.loads((folder / f"paid_{step}.json").read_text())
    return {"quote_usd": paid["tries"][0]["quote_usd"] if paid["tries"] else 0.0, "cap_usd": paid["cap_usd"],
            "spent_usd": paid["spent_usd"], "answers_from": result["counts"]}


def run_mapping(pool: pd.DataFrame, extraction_uri: str, taxonomy_file: Path, settings: MappingSettings,
                folder: Path, previous_folder: Path, caps_usd: dict[str, float] | None = None, run: bool = False,
                run_kind: str = "update", run_name: str | None = None) -> dict | None:
    """
    Map a table of organizations and write the run's folder.

    Parameters:
        pool: One row per organization, with the columns in inputs.POOL_COLUMNS.
        extraction_uri: The published activity extraction run that has the organizations' lines of work.
        taxonomy_file: The taxonomy workbook.
        settings: The taxonomy's settings, with its adopted method.
        folder: This run's own new folder.
        previous_folder: The run this one updates. Nothing in it is changed.
        caps_usd: The most each paid step may cost, as approved: "full_pass", "checker", "deep_pass". A step that
            is not named is not approved.
        run: False makes no calls.
        run_kind: "update". The others are not built yet.
        run_name: The name shown as the source in the dashboard's evidence. The folder's name if not given.

    Returns:
        The export's tables (export.build_export), or None when there are calls to pay for and run is False.
    """
    folder, previous_folder = Path(folder), Path(previous_folder)
    caps = caps_usd or {}
    if run_kind not in RUN_KINDS:
        raise ValueError(f"run_kind can be {RUN_KINDS}, not {run_kind!r}")
    if run_kind != "update":
        raise NotImplementedError(f"The {run_kind!r} run needs the tuning code, which is not in the engine yet. "
                                  "Only 'update' runs are built.")
    if unknown := set(caps) - set(PAID_STEPS):
        raise ValueError(f"caps_usd names {sorted(unknown)}; the paid steps are {PAID_STEPS}")
    if folder.resolve() == previous_folder.resolve() or (folder / RECORD_FILE).exists():
        raise FileExistsError(f"{folder} holds a finished run. Give this run its own folder.")

    # the taxonomy and its method, which must be the previous run's
    nodes = load_nodes(taxonomy_file, settings)
    deepest_entries = load_deepest(taxonomy_file, nodes, settings)
    question_sets = build_question_sets(add_question_text(nodes, settings, deepest_entries), settings)
    method = method_record(taxonomy_file, nodes, deepest_entries, question_sets, settings)
    previous = read_previous_run(previous_folder, settings)
    stop_if_method_changed(previous["record"]["method"], method)

    # the organizations and their texts
    orgs, units = build_inputs(pool, *read_extraction(extraction_uri))
    n_new_orgs = int((~orgs["uid"].isin(previous["uids"])).sum())
    n_new_texts = int((~units[UNIT_ID].isin(previous["unit_ids"])).sum())
    print(f"{len(orgs):,} organizations ({n_new_orgs:,} not in the previous run), "
          f"{len(units):,} texts ({n_new_texts:,} not in the previous run)")

    # Jev's full pass. A text without scores would look like a text that matches nothing, so all must be there
    scored = full_pass(units, question_sets, settings, folder, caps.get("full_pass"), run, previous["full_pass"])
    if scored is None:
        print("The checker and the deep pass can be quoted once the full pass is done.")
        return None
    stop_if_unfinished("full_pass", scored["not_answered"])
    if len(scored["not_answered"]):
        raise RuntimeError(f"full_pass: {len(scored['not_answered']):,} requests failed {MAX_ERRORS} times, so their "
                           "texts have no scores. Find the cause before going on.")
    scores = scored["scores"]

    # the checker, then the deep pass. Its parents can depend on the checker's answers
    checked = run_checker(units, scores, nodes, deepest_entries, settings, folder, caps.get("checker"), run,
                          previous["checker"])
    matched = None
    if settings.deep_pass_from is None:
        if checked is None:
            print("The deep pass can be quoted once the checker is done: it asks only about matched parents.")
            return None
        matched = matched_entries(units, nodes, scores, checked["checks"], settings)
    parents = deep_pass_parents(scores, nodes, deepest_entries, settings, matched)
    deep = deep_pass(units, parents, nodes, deepest_entries, settings, folder, caps.get("deep_pass"), run,
                     previous["deep_pass"])
    if checked is None or deep is None:
        return None
    stop_if_unfinished("checker", checked["not_answered"])
    stop_if_unfinished("deep_pass", deep["not_answered"])

    # the export
    run_name = run_name or folder.name
    checks = checked["checks"]
    tables, summary = build_export(orgs, units, nodes, deepest_entries, scores, checks, deep["scores"], run_name,
                                   f"{settings.checker_version}, {settings.checker_model}", settings)
    write_export(tables, folder / EXPORT_FOLDER, settings)

    # what the next update run will read
    run_tables = {"nodes": nodes, "deepest_entries": deepest_entries, "orgs": orgs, "units": units, "scores": scores,
                  "deepest_scores": deep["scores"], "checks": checks,
                  "checker_requests": requests_table(checked["requests"])}
    for name, table in run_tables.items():
        table.to_parquet(folder / TABLE_FILES[name], index=False)
    (folder / QUESTIONS_FILE).write_text(json.dumps(question_sets, indent=1))

    # an unanswered pair is a failed call, or an entry the checker left out of an answered one
    failed_texts = checked["not_answered"]["given_id"].str.removeprefix(REQUEST_PREFIX)
    unanswered = checks[~checks["answered"]]
    results = {"full_pass": scored, "checker": checked, "deep_pass": deep}
    record = {
        "run": run_name, "run_kind": run_kind, "run_date": date.today().isoformat(),
        "previous_run": str(previous_folder.resolve()), "extraction": extraction_uri,
        "organizations": len(orgs), "texts": len(units),
        "organizations_not_in_previous_run": n_new_orgs, "texts_not_in_previous_run": n_new_texts,
        # an update run labels nothing: its precision and recall are still the ones measured on these
        "label_runs": previous["record"]["label_runs"],
        "method": method, "steps": {step: step_record(step, results[step], folder) for step in PAID_STEPS},
        "calls_failed": {step: len(results[step]["not_answered"]) for step in PAID_STEPS},
        "entries_the_checker_left_out": int((~unanswered[UNIT_ID].isin(failed_texts)).sum()),
        "export": summary, "files": TABLE_FILES,
    }
    # written last: a folder without it is an unfinished run
    (folder / RECORD_FILE).write_text(json.dumps(record, indent=2))
    print(f"Run finished: {folder / RECORD_FILE}")
    return tables
