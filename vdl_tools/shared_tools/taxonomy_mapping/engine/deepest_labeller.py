"""
The labeller of the deepest level
=================================

For each text and each checked-level entry the labeller said yes to (labeller.py), the same model answers which of
that entry's children the text fits (One Earth: a Solution's Sub-Terms). One call per (text, parent). The calls about
one parent start with the same instructions.

``deepest_cutoffs`` then measures how well each cutoff on Jev's score finds these labels.
"""

import json
from datetime import date
from pathlib import Path
from typing import Literal

import numpy as np
import pandas as pd
from pydantic import BaseModel

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.labeller import (
    closest_to_yes,
    entry_path,
    stop_if_answer_not_explained,
)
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
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import N_RESAMPLES, SEED, rates
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings, TuningSettings

LABELLER_WORKERS = 24

# For the quote: output tokens per call, plus per answer (measured on One Earth's trial, 2026-12-19)
OUTPUT_TOKENS_PER_CALL = 300
OUTPUT_TOKENS_PER_ANSWER = 80

CUTOFFS = (0.5, 0.6, 0.7, 0.75, 0.8, 0.85, 0.9)


class ChildAnswer(BaseModel):
    """The labeller's answer about one child."""

    entry_id: str
    entry_name: str
    answer: Literal["yes", "partly_general", "partly_specific", "no"]
    difficult: bool
    sibling_id: str
    reason: str


class ChildAnswers(BaseModel):
    """One call's answers: one per child of the parent."""

    entries: list[ChildAnswer]


def pairs_to_label(labels: pd.DataFrame, units: pd.DataFrame, deepest_entries: pd.DataFrame,
                   settings: MappingSettings) -> pd.DataFrame:
    """The (text, parent) pairs to ask about: every checked-level yes whose entry has children, with the text."""
    yes = labels[(labels["level"] == settings.checked_level) & (labels["answer"] == "yes")]
    has_children = pd.MultiIndex.from_frame(yes[settings.levels]).isin(
        pd.MultiIndex.from_frame(deepest_entries[settings.levels]))
    pairs = yes.loc[has_children, [UNIT_ID, "node_id"]].merge(units[[UNIT_ID, "uid", "unit_kind", "state"]], on=UNIT_ID)
    return pairs.sort_values(["node_id", UNIT_ID]).reset_index(drop=True)


def parent_instructions(parent: pd.Series, children: pd.DataFrame, settings: MappingSettings,
                        tuning: TuningSettings) -> str:
    """The fixed first part of every call about one parent: the project's instructions, the parent, its children."""
    checked, deepest = settings.checked_level, settings.deepest_level
    blocks = [f"[{child[settings.deepest_id_column]}] {deepest}: {child[deepest]}\nDefinition: {child['Definition']}"
              for _, child in children.iterrows()]
    return (f"{tuning.deepest_labeller_instructions}"
            f"## The {checked}\n\n[{parent['node_id']}] {checked}: {parent['name']}\n"
            f"Path: {entry_path(parent, settings)}\nDefinition: {parent['Definition']}\n\n"
            f"## Its {settings.deepest_level_plural}\n\n" + "\n\n".join(blocks) + "\n")


def read_answers(responses: dict[str, dict], pairs: pd.DataFrame, children: pd.DataFrame,
                 settings: MappingSettings) -> pd.DataFrame:
    """
    One row per (text, child) for every answered pair.

    A child the labeller skipped has the answer "missing". An answer about an id that is not one of the parent's
    children is dropped.

    Parameters:
        responses: By request id, "<parent's node_id>::<activity_id>".
        pairs: From pairs_to_label.
        children: The deepest entries, with their parent's node_id.
        settings: The taxonomy's settings.
    """
    child_id = settings.deepest_id_column
    given = []
    for request_id, response in responses.items():
        parent_id, unit_id = request_id.split("::", 1)
        for entry in ChildAnswers.model_validate_json(response["response_text"]).entries:
            given.append({UNIT_ID: unit_id, "node_id": parent_id, **entry.model_dump()})
    given = pd.DataFrame(given, columns=[UNIT_ID, "node_id", *ChildAnswer.model_fields])
    given = given.drop(columns="entry_name").rename(columns={"entry_id": child_id})
    given = given.drop_duplicates([UNIT_ID, "node_id", child_id])

    # every child of every answered pair, so a skipped one shows
    asked = pairs[(pairs["node_id"] + "::" + pairs[UNIT_ID]).isin(set(responses))]
    out = asked[[UNIT_ID, "uid", "node_id"]].merge(
        children[["node_id", child_id, *settings.levels, settings.deepest_level]], on="node_id")
    out = out.merge(given, on=[UNIT_ID, "node_id", child_id], how="left")
    out["answer"] = out["answer"].fillna("missing")
    out["difficult"] = out["difficult"].eq(True)
    return out


def organization_labels(answers: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """The label of each (organization, child): the answer closest to yes over its texts."""
    child_id = settings.deepest_id_column
    return closest_to_yes(answers["answer"], [answers["uid"], answers[child_id]]).rename("answer").reset_index()


def run_deepest_labeller(units: pd.DataFrame, labels: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                         settings: MappingSettings, tuning: TuningSettings, folder: Path,
                         cap_usd: float | None = None, run: bool = False) -> dict[str, pd.DataFrame] | None:
    """
    Label the deepest level on a sample and write the labels in ``folder``.

    Parameters:
        units: The sample's texts, with activity_id, uid, unit_kind and state.
        labels: The sample's labels per text ("activity_labels" from labeller.run_labeller).
        nodes, deepest_entries: From taxonomy.load_nodes and load_deepest.
        settings, tuning: The taxonomy's settings.
        folder: This sample's own folder for the deepest level.
        cap_usd: The most this may cost, as approved. None means not approved.
        run: False prints the quote and makes no calls.

    Returns:
        None if calls are needed and run is False. Otherwise the tables it wrote, by file name: answers (per text) and
        org_labels (per organization).
    """
    stop_if_answer_not_explained(tuning.deepest_labeller_instructions, ChildAnswer)
    pairs = pairs_to_label(labels, units, deepest_entries, settings)
    checked = nodes[nodes["level"] == settings.checked_level].set_index("node_id", drop=False)
    children = deepest_entries.merge(checked[settings.levels].reset_index(), on=settings.levels)

    name = f"{settings.project} {settings.deepest_level} labeller {tuning.deepest_labeller_version}"
    price = PRICES[tuning.labeller_model]
    options = {"text_format": ChildAnswers, "reasoning": {"effort": tuning.labeller_effort},
               "max_output_tokens": tuning.labeller_max_output_tokens, "extra_body": GATEWAY_CACHING}
    with open_session() as session:
        # one group per parent: each has its own instructions
        groups = []
        for parent_id, texts in pairs.groupby("node_id"):
            its_children = children[children["node_id"] == parent_id]
            instructions = parent_instructions(checked.loc[parent_id], its_children, settings, tuning)
            requests = {f"{parent_id}::{unit_id}": f"{settings.text_headings[kind]}:\n{state}"
                        for unit_id, kind, state in zip(texts[UNIT_ID], texts["unit_kind"], texts["state"])}
            tokens = OUTPUT_TOKENS_PER_CALL + OUTPUT_TOKENS_PER_ANSWER * len(its_children)
            groups.append(RequestGroup(
                cache=claude_cache(session, instructions, tuning.labeller_model, name),
                requests=list(requests.items()),
                quoted_usd=quote_claude_calls(requests, instructions, dict.fromkeys(requests, tokens), price),
                call_kwargs=options))
        step = run_paid_step("deepest_labeller", groups, price, cap_usd, folder, run=run,
                             max_workers=LABELLER_WORKERS, warm_up=True)
    if step is None:
        return None
    stop_if_unfinished("deepest_labeller", step["failed"])

    responses = {request_id: response for group in step["answers"] for request_id, response in group.items()}
    answers = read_answers(responses, pairs, children, settings)
    tables = {"answers": answers, "org_labels": organization_labels(answers, settings)}
    for name, table in tables.items():
        table.to_parquet(Path(folder) / f"{name}.parquet", index=False)
    record = {"run_date": date.today().isoformat(), "model": tuning.labeller_model, "effort": tuning.labeller_effort,
              "prompt_version": tuning.deepest_labeller_version, "n_orgs": int(pairs["uid"].nunique()),
              "n_calls": len(pairs), "n_no_answer": len(step["failed"]),
              "n_skipped": int((answers["answer"] == "missing").sum()), "cost_usd": step["record"]["spent_usd"]}
    (Path(folder) / "run.json").write_text(json.dumps(record, indent=2))
    return tables


# ---------------------------------------------------------------------------
# The cutoff on Jev's score (no calls)
# ---------------------------------------------------------------------------

def deepest_cutoffs(answers: pd.DataFrame, matches: pd.DataFrame, deepest_scores: pd.DataFrame, orgs: list[str],
                    settings: MappingSettings, cutoffs: tuple = CUTOFFS) -> pd.DataFrame:
    """
    Precision and recall of the deepest level at each cutoff on Jev's score, in two ways.

    - "under the right parents": per text, only under the parents the labeller said yes to. It shows what the cutoff
      does by itself.
    - "as mapped": per organization, under the parents the mapping matched. An entry under a wrong parent is wrong.

    Parameters:
        answers: From run_deepest_labeller.
        matches: The mapping's checked-level matches on the sample's texts (activity_id, uid, node_id).
        deepest_scores: Jev's scores, with activity_id, node_id (the parent), the deepest id and prob.
        orgs: Every organization of the sample, also those with no label.
        settings: The taxonomy's settings.
        cutoffs: The cutoffs to try.

    Returns:
        measures.rates, with one version per cutoff and a "way" column.
    """
    child_id = settings.deepest_id_column
    draws = np.random.default_rng(SEED).integers(0, len(orgs), (N_RESAMPLES, len(orgs)))

    def counts(assigned: pd.DataFrame, right: pd.DataFrame) -> np.ndarray:
        """Per organization: how many are assigned, assigned and right, and right. All columns of both must agree."""
        both = assigned.merge(right, on=list(right.columns))
        return np.column_stack([table.groupby("uid").size().reindex(orgs, fill_value=0)
                                for table in (assigned, both, right)])

    # one row per (text, child), or per (organization, child)
    text_columns, org_columns = ["uid", UNIT_ID, "node_id", child_id], ["uid", child_id]
    yes = answers[answers["answer"] == "yes"]
    under_yes = answers.merge(deepest_scores[[UNIT_ID, "node_id", child_id, "prob"]], on=[UNIT_ID, "node_id", child_id])
    under_match = matches[["uid", UNIT_ID, "node_id"]].merge(deepest_scores, on=[UNIT_ID, "node_id"])
    ways = {"under the right parents": (under_yes, text_columns), "as mapped": (under_match, org_columns)}
    tables = []
    for way, (candidates, columns) in ways.items():
        right = yes[columns].drop_duplicates()
        by_cutoff = {cutoff: counts(candidates.loc[candidates["prob"] >= cutoff, columns].drop_duplicates(), right)
                     for cutoff in cutoffs}
        tables.append(rates(by_cutoff, draws).rename(columns={"version": "cutoff"}).assign(way=way))
    return pd.concat(tables, ignore_index=True)
