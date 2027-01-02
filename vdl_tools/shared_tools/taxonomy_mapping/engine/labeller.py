"""
The labeller: the reference answers for a sample
================================================

A stronger model (Claude Opus) reads each text of a sample and answers, entry by entry, whether it fits. Rules, bands
and the checker are measured against these labels. Two kinds of request:

- **Check a list** (task B, every text): the entries Jev scored at the list floor or more, without the scores. The
  labeller answers each one and can add others. These answers are the labels.
- **From scratch** (task A, a random share of the texts): the whole taxonomy and no list. It shows whether the list
  leaves out entries that fit.

The parents of a yes are made yes. The instructions are each project's own (``TuningSettings``).
"""

import json
from datetime import date
from pathlib import Path
from typing import Literal, get_args

import pandas as pd
from pydantic import BaseModel

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.paid_steps import (
    GATEWAY_CACHING,
    PRICES,
    RequestGroup,
    claude_cache,
    open_session,
    quote_claude_calls,
    run_paid_step,
    stop_if_unfinished,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings, TuningSettings

LABELLER_WORKERS = 8

# How a request's id and text start. Part of the cache's key, so changing them means paying again.
CHECK_A_LIST, FROM_SCRATCH = "B", "A"

FROM_SCRATCH_SEED = 2026        # which texts are also labelled from scratch

# For the quote: output tokens per call, plus per listed entry (measured on 4,631 of One Earth's calls, December 2026)
OUTPUT_TOKENS_PER_LIST = 271
OUTPUT_TOKENS_PER_ENTRY = 117
OUTPUT_TOKENS_FROM_SCRATCH = 663

# From furthest from a yes to yes. An organization's answer is the last of these that any of its texts got.
ANSWER_ORDER = ("missing", "no", "partly_general", "partly_adjacent", "partly_specific", "yes")


class EntryAnswer(BaseModel):
    """The labeller's answer about one entry. ``missing`` (what a yes would need) comes before the answer on purpose."""

    entry_id: str
    entry_name: str
    missing: Literal["text", "definition", "nothing"]
    answer: Literal["yes", "partly_general", "partly_specific", "partly_adjacent", "no"]
    difficult: bool
    sibling_id: str
    reason: str


class TextLabels(BaseModel):
    """One call's answers, plus the text's quality and a name for an entry the taxonomy lacks (or "")."""

    text_quality: Literal["specific", "generic", "about_something_else", "too_thin"]
    missing_entry: str
    entries: list[EntryAnswer]


# ---------------------------------------------------------------------------
# What the labeller is sent
# ---------------------------------------------------------------------------

def stop_if_answer_not_explained(instructions: str, schema: type[BaseModel]) -> None:
    """Stop if the instructions don't name every answer the labeller may give: each one written `like this`."""
    options = get_args(schema.model_fields["answer"].annotation)
    not_named = [option for option in options if f"`{option}`" not in instructions]
    if not_named:
        raise ValueError(f"The labeller's instructions don't explain these answers: {', '.join(not_named)}")


def entry_path(node: pd.Series, settings: MappingSettings) -> str:
    """The entry's path down to its own level, e.g. "Energy > Power > Solar"."""
    return " > ".join(node[level] for level in settings.levels if node[level] is not None)


def full_instructions(nodes: pd.DataFrame, deepest_entries: pd.DataFrame, settings: MappingSettings,
                      tuning: TuningSettings) -> str:
    """The fixed first part of every call: the project's instructions, then every entry with its definition."""
    choice = settings.children_in_question["labeller"]
    if choice == "complete list":
        raise NotImplementedError("The labeller's wording for children as a complete list has not been written yet")
    children = deepest_entries.assign(line="- " + deepest_entries[settings.deepest_level] + ": "
                                           + deepest_entries["Definition"])
    children = children.groupby(settings.levels, sort=False)["line"].agg("\n".join)

    blocks = []
    for _, node in nodes.iterrows():
        block = (f"[{node['node_id']}] {node['level']}: {node['name']}\nPath: {entry_path(node, settings)}\n"
                 f"Definition: {node['Definition']}")
        note = tuning.labeller_notes.get((node["level"], node["name"]))
        if note:
            block += f"\nScope note: {note}"
        path = tuple(node[settings.levels])
        if choice == "examples" and path in children.index:
            block += f"\n{settings.deepest_level_plural}:\n{children[path]}"
        blocks.append(block)
    return tuning.labeller_instructions + "\n" + "\n\n".join(blocks) + "\n"


def entries_to_ask(scores: pd.DataFrame, nodes: pd.DataFrame, tuning: TuningSettings) -> pd.DataFrame:
    """The (text, entry) pairs Jev scored at the list floor or more. Each text's entries are in taxonomy order."""
    listed = scores.loc[scores["prob"] >= tuning.list_floor, [UNIT_ID, "node_id", "prob"]]
    position = {node_id: i for i, node_id in enumerate(nodes["node_id"])}
    listed = listed.assign(position=listed["node_id"].map(position)).sort_values([UNIT_ID, "position"])
    return listed.drop(columns="position").reset_index(drop=True)


def build_requests(units: pd.DataFrame, listed: pd.DataFrame, nodes: pd.DataFrame, from_scratch: set[str],
                   settings: MappingSettings) -> dict[str, str]:
    """
    Every request, as {request id: text}.

    A text with nothing on its list has no "check a list" request: all its entries count as no. ``from_scratch``
    holds the texts that are also labelled from scratch.
    """
    shown = {node["node_id"]: f"[{node['node_id']}] {node['level']}: {entry_path(node, settings)}"
             for _, node in nodes.iterrows()}
    list_of = listed["node_id"].map(shown).groupby(listed[UNIT_ID], sort=False).agg("\n".join).to_dict()

    requests = {}
    for unit_id, kind, state in zip(units[UNIT_ID], units["unit_kind"], units["state"]):
        text = f"{settings.text_headings[kind]}:\n{state}"
        if unit_id in list_of:
            requests[f"{CHECK_A_LIST}::{unit_id}"] = (f"TASK {CHECK_A_LIST}\n\n{text}\n\n"
                                                      f"Entries to answer about:\n{list_of[unit_id]}")
        if unit_id in from_scratch:
            requests[f"{FROM_SCRATCH}::{unit_id}"] = f"TASK {FROM_SCRATCH}\n\n{text}"
    return requests


def expected_output_tokens(requests: dict[str, str], listed: pd.DataFrame) -> dict[str, float]:
    """The output tokens each request is expected to take, for the quote."""
    n_listed = listed.groupby(UNIT_ID).size()
    tokens = {}
    for request_id in requests:
        task, unit_id = request_id.split("::", 1)
        tokens[request_id] = (OUTPUT_TOKENS_FROM_SCRATCH if task == FROM_SCRATCH
                              else OUTPUT_TOKENS_PER_LIST + OUTPUT_TOKENS_PER_ENTRY * n_listed[unit_id])
    return tokens


# ---------------------------------------------------------------------------
# From answers to labels
# ---------------------------------------------------------------------------

def read_answers(responses: dict[str, dict], nodes: pd.DataFrame,
                 listed: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Read the labeller's responses.

    Returns:
        answers: one row per (task, text, entry), with on_list (False for an entry the labeller added). Answers about
            an id that is not in the taxonomy are dropped.
        calls: one row per call: text_quality, missing_entry, refused (it came back empty) and n_unknown (answers
            dropped).
    """
    answers, calls = [], []
    known = set(nodes["node_id"])
    for request_id, response in responses.items():
        task, unit_id = request_id.split("::", 1)
        call = {"task": task, UNIT_ID: unit_id, "text_quality": None, "missing_entry": "", "refused": True,
                "n_unknown": 0}
        if (response["response_text"] or "").strip():
            labels = TextLabels.model_validate_json(response["response_text"])
            call.update(text_quality=labels.text_quality, missing_entry=labels.missing_entry, refused=False,
                        n_unknown=sum(entry.entry_id not in known for entry in labels.entries))
            answers += [{"task": task, UNIT_ID: unit_id, **entry.model_dump()} for entry in labels.entries]
        calls.append(call)

    answers = pd.DataFrame(answers, columns=["task", UNIT_ID, *EntryAnswer.model_fields])
    answers = answers.rename(columns={"entry_id": "node_id"})
    answers = answers[answers["node_id"].isin(known)].drop_duplicates(["task", UNIT_ID, "node_id"])
    on_list = pd.MultiIndex.from_frame(listed[[UNIT_ID, "node_id"]])
    answers["on_list"] = (pd.MultiIndex.from_frame(answers[[UNIT_ID, "node_id"]]).isin(on_list)
                          & (answers["task"] == CHECK_A_LIST))
    return answers.reset_index(drop=True), pd.DataFrame(calls)


def entries_above(nodes: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """Each entry with every entry above it: columns node_id and above_id."""
    paths = [tuple(name for name in path if isinstance(name, str)) for path in nodes[settings.levels].to_numpy()]
    id_of = dict(zip(paths, nodes["node_id"]))
    pairs = [(node_id, id_of[path[:depth]]) for path, node_id in id_of.items() for depth in range(1, len(path))]
    return pd.DataFrame(pairs, columns=["node_id", "above_id"])


def add_parents(answers: pd.DataFrame, nodes: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """
    Make the entries above every yes a yes too, adding the ones that were not answered.

    ``yes_from_child`` marks an entry that is yes only because one below it is. ``answer_own`` keeps the labeller's
    own answer (empty if it gave none).
    """
    yes = answers.loc[answers["answer"] == "yes", [UNIT_ID, "node_id"]]
    yes = yes.merge(entries_above(nodes, settings), on="node_id")
    above = yes[[UNIT_ID, "above_id"]].drop_duplicates().rename(columns={"above_id": "node_id"})
    out = answers.assign(answer_own=answers["answer"]).merge(
        above.assign(yes_from_child=True), on=[UNIT_ID, "node_id"], how="outer")
    out["yes_from_child"] = out["yes_from_child"].eq(True) & (out["answer"] != "yes")
    out.loc[out["yes_from_child"], "answer"] = "yes"
    return out


def make_labels(answers: pd.DataFrame, scores: pd.DataFrame, nodes: pd.DataFrame,
                settings: MappingSettings) -> pd.DataFrame:
    """
    The label of each (text, entry): the "check a list" answers, with the parents of a yes made yes.

    ``added`` marks entries the labeller added to the list; ``prob`` is Jev's score. An entry without a row is a no.
    """
    columns = [UNIT_ID, "node_id", "missing", "answer", "on_list", "difficult", "sibling_id", "reason"]
    labels = add_parents(answers.loc[answers["task"] == CHECK_A_LIST, columns], nodes, settings)
    # a parent that was not answered has no flags
    for flag in ("on_list", "difficult"):
        labels[flag] = labels[flag].eq(True)
    labels["added"] = labels["reason"].notna() & ~labels["on_list"]
    labels = labels.merge(scores[[UNIT_ID, "node_id", "prob"]], on=[UNIT_ID, "node_id"], how="left")
    return labels.merge(nodes[["node_id", "level", *settings.levels]], on="node_id")


def compare_from_scratch(answers: pd.DataFrame, labels: pd.DataFrame, from_scratch: set[str], scores: pd.DataFrame,
                         nodes: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """
    The answers given from scratch next to the labels, on the texts that have both.

    ``missed_by_list``: yes from scratch, but not in the labels. ``only_in_label``: the reverse.
    """
    scratch = answers.loc[answers["task"] == FROM_SCRATCH, [UNIT_ID, "node_id", "answer"]]
    scratch = add_parents(scratch, nodes, settings)[[UNIT_ID, "node_id", "answer"]]
    label = labels.loc[labels[UNIT_ID].isin(from_scratch), [UNIT_ID, "node_id", "answer", "on_list", "added"]]
    out = scratch.merge(label, on=[UNIT_ID, "node_id"], how="outer", suffixes=("_scratch", "_label"))
    for column in ("answer_scratch", "answer_label"):
        out[column] = out[column].fillna("no")
    out["missed_by_list"] = (out["answer_scratch"] == "yes") & (out["answer_label"] != "yes")
    out["only_in_label"] = (out["answer_label"] == "yes") & (out["answer_scratch"] != "yes")
    out = out.merge(scores[[UNIT_ID, "node_id", "prob"]], on=[UNIT_ID, "node_id"], how="left")
    return out.merge(nodes[["node_id", "level", *settings.levels]], on="node_id")


def closest_to_yes(answers: pd.Series, keys: list[pd.Series]) -> pd.Series:
    """The answer closest to yes in each group (see ANSWER_ORDER)."""
    order = {answer: i for i, answer in enumerate(ANSWER_ORDER)}
    return answers.map(order).groupby(keys).max().map(dict(enumerate(ANSWER_ORDER)))


def organization_labels(labels: pd.DataFrame, units: pd.DataFrame) -> pd.DataFrame:
    """
    The label of each (organization, entry): the answer closest to yes over its texts.

    ``n_yes_lines`` counts the lines of work with a yes, ``yes_description`` says whether the description has one, and
    ``yes_core`` whether a core line of work does.
    """
    labels = labels.merge(units[[UNIT_ID, "uid", "unit_kind", "prominence"]], on=UNIT_ID)
    yes = labels["answer"] == "yes"
    labels["yes_line"] = yes & (labels["unit_kind"] == "line of work")
    labels["yes_description"] = yes & (labels["unit_kind"] == "description")
    labels["yes_core"] = yes & (labels["prominence"] == "core")
    out = labels.groupby(["uid", "node_id"]).agg(
        n_yes_lines=("yes_line", "sum"), yes_description=("yes_description", "any"), yes_core=("yes_core", "any"),
        difficult=("difficult", "any"))
    out["answer"] = closest_to_yes(labels["answer"], [labels["uid"], labels["node_id"]])
    return out.reset_index()


# ---------------------------------------------------------------------------
# One sample
# ---------------------------------------------------------------------------

def run_labeller(units: pd.DataFrame, scores: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                 settings: MappingSettings, tuning: TuningSettings, folder: Path, from_scratch_share: float = 0,
                 cap_usd: float | None = None, run: bool = False) -> dict[str, pd.DataFrame] | None:
    """
    Label a sample's texts and write the labels in ``folder``.

    Parameters:
        units: The sample's texts, with activity_id, uid, unit_kind, prominence and state.
        scores: Jev's score of every (text, entry).
        nodes, deepest_entries: From taxonomy.load_nodes and load_deepest.
        settings, tuning: The taxonomy's settings.
        folder: This sample's own folder.
        from_scratch_share: The share of the texts also labelled from scratch. Use about 0.25 on the first sample of
            a new taxonomy or a new labeller, to see whether the list misses entries.
        cap_usd: The most this may cost, as approved. None means not approved.
        run: False prints the quote and makes no calls.

    Returns:
        None if calls are needed and run is False. Otherwise the tables it wrote, by file name: units, jev_scores,
        answers, calls, activity_labels (per text), org_labels (per organization) and check (from scratch next to the
        labels). ``run.json`` holds the method and the counts.
    """
    unscored = set(units[UNIT_ID]) - set(scores[UNIT_ID])
    if unscored:
        raise ValueError(f"{len(unscored):,} texts have no Jev scores, so no list: {sorted(unscored)[:3]}")
    scores = scores[scores[UNIT_ID].isin(set(units[UNIT_ID]))]

    stop_if_answer_not_explained(tuning.labeller_instructions, EntryAnswer)
    instructions = full_instructions(nodes, deepest_entries, settings, tuning)
    listed = entries_to_ask(scores, nodes, tuning)
    from_scratch = set(units[UNIT_ID].sample(frac=from_scratch_share, random_state=FROM_SCRATCH_SEED))
    requests = build_requests(units, listed, nodes, from_scratch, settings)

    price = PRICES[tuning.labeller_model]
    options = {"text_format": TextLabels, "reasoning": {"effort": tuning.labeller_effort},
               "max_output_tokens": tuning.labeller_max_output_tokens, "extra_body": GATEWAY_CACHING}
    with open_session() as session:
        group = RequestGroup(
            cache=claude_cache(session, instructions, tuning.labeller_model,
                               f"{settings.project} labeller {tuning.labeller_version}"),
            requests=list(requests.items()),
            quoted_usd=quote_claude_calls(requests, instructions, expected_output_tokens(requests, listed), price),
            call_kwargs=options)
        step = run_paid_step("labeller", [group], price, cap_usd, folder, run=run, max_workers=LABELLER_WORKERS,
                             warm_up=True)
    if step is None:
        return None
    stop_if_unfinished("labeller", step["failed"])

    answers, calls = read_answers(step["answers"][0], nodes, listed)
    labels = make_labels(answers, scores, nodes, settings)
    tables = {"units": units.assign(checked=units[UNIT_ID].isin(from_scratch)), "jev_scores": scores,
              "answers": answers, "calls": calls, "activity_labels": labels,
              "org_labels": organization_labels(labels, units),
              "check": compare_from_scratch(answers, labels, from_scratch, scores, nodes, settings)}
    for name, table in tables.items():
        table.to_parquet(Path(folder) / f"{name}.parquet", index=False)

    # a text with no answer reads as "nothing fits", so say how many there are
    n_no_answer = len(step["failed"]) + int(calls["refused"].sum())
    if n_no_answer:
        print(f"  WARNING: {n_no_answer:,} requests have no answer; their entries count as no")
    record = {"run_date": date.today().isoformat(), "model": tuning.labeller_model, "effort": tuning.labeller_effort,
              "prompt_version": tuning.labeller_version, "list_floor": tuning.list_floor,
              "children_in_question": settings.children_in_question["labeller"],
              "from_scratch_share": from_scratch_share, "n_orgs": int(units["uid"].nunique()), "n_units": len(units),
              "n_checked": len(from_scratch), "n_calls": len(requests), "n_no_answer": n_no_answer,
              "n_unknown_ids": int(calls["n_unknown"].sum()), "cost_usd": step["record"]["spent_usd"]}
    (Path(folder) / "run.json").write_text(json.dumps(record, indent=2))
    return tables
