"""
Jev's scores: the full pass and the deep pass
=============================================

- ``full_pass`` asks Jev about every entry of the three levels, for every text.
- ``deep_pass`` asks about the deepest entries (One Earth: Sub-Terms), only under some parents.
  ``deep_pass_parents`` picks those parents, by the setting ``deep_pass_from``.

Both keep every score; the cutoffs are applied later, by the match rule and the export. Each request's
answer comes from the first of these that has it:

1. the previous run's stored scores, when the text and the questions are the same;
2. the prompt cache;
3. a paid call, inside the approved cap (paid_steps.py). Without ``run=True`` no call is made.

Moved from oneearth/jev/solutions (oe_jev.py, score_step1.py and score_step2.py). Re-scoring only the
entries that a new taxonomy version changed is not here yet: an update run keeps its taxonomy.
"""

import json
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.paid_steps import (
    PRICES,
    RequestGroup,
    open_session,
    run_paid_step,
    token_cost,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings
from vdl_tools.shared_tools.taxonomy_mapping.engine.taxonomy import yes_no_question

JEV_MODEL = "typesafe-ai/jev"
JEV_WORKERS = 16
JEV_BATCH_SIZE = 1000

# Input tokens of one request, fitted on One Earth's 506,199 requests of December 2026 (both passes):
# a fixed part, plus this much per question and per character of the questions and of the text.
# On Drawdown's requests, which were not used for the fit, it is 12% (full pass) and 7% (deep pass) too high.
TOKENS_FIXED = 261
TOKENS_PER_QUESTION = 6.69
TOKENS_PER_QUESTION_CHAR = 0.2022
TOKENS_PER_TEXT_CHAR = 0.2177


# ---------------------------------------------------------------------------
# Requests
# ---------------------------------------------------------------------------

def jev_cache(session, questions: dict[str, dict], prompt_name: str):
    """The prompt cache for one set of questions. The name is only a label; the questions are the key."""
    from vdl_tools.shared_tools.openai.prompt_response_cache_jev import JevPromptResponseCacheSQL
    return JevPromptResponseCacheSQL(session, questions, prompt_name=prompt_name)


def input_tokens(texts: pd.Series, questions: dict[str, dict]) -> pd.Series:
    """Estimated input tokens of asking these questions about each text."""
    question_chars = sum(len(question["instructions"]) + sum(len(c) for c in question.get("criteria", {}).values())
                         for question in questions.values())
    fixed = TOKENS_FIXED + TOKENS_PER_QUESTION * len(questions) + TOKENS_PER_QUESTION_CHAR * question_chars
    return fixed + TOKENS_PER_TEXT_CHAR * texts.str.len()


def jev_requests(session, units: pd.DataFrame, questions: dict[str, dict], prompt_name: str) -> RequestGroup:
    """One request per text, all with the same questions."""
    dollars = [token_cost(PRICES[JEV_MODEL], plain_input=tokens) for tokens in input_tokens(units["state"], questions)]
    return RequestGroup(cache=jev_cache(session, questions, prompt_name),
                        requests=list(zip(units[UNIT_ID], units["state"])),
                        quoted_usd=dict(zip(units[UNIT_ID], dollars)))


def answers_to_scores(answers: dict[str, dict], questions: dict[str, dict], id_column: str) -> pd.DataFrame:
    """One row per (text, question) with Jev's score, from the stored responses of one request group."""
    question_ids = list(questions)
    probs = []
    for unit_id, response in answers.items():
        answer = json.loads(response["response_text"])
        if missing := set(question_ids) - set(answer):
            raise ValueError(f"Jev's answer about {unit_id} has no score for {sorted(missing)[:5]}")
        probs += [answer[question]["noul"] for question in question_ids]
    return pd.DataFrame({UNIT_ID: np.repeat(np.array(list(answers), dtype=object), len(question_ids)),
                         id_column: np.tile(np.array(question_ids, dtype=object), len(answers)),
                         "prob": np.array(probs, dtype=float)})


def unchanged_texts(units: pd.DataFrame, previous_units: pd.DataFrame) -> set[str]:
    """Ids of the texts that read exactly the same in the previous run."""
    both = units[[UNIT_ID, "state"]].merge(previous_units[[UNIT_ID, "state"]], on=[UNIT_ID, "state"])
    return set(both[UNIT_ID])


def count_sources(n_stored: int, step: dict) -> dict[str, int]:
    """How many requests were answered from each source; printed, and kept for the run record."""
    counts = {"stored files": n_stored, "cache": step["n_from_cache"], "new calls": step["n_new"],
              "not answered": len(step["failed"])}
    print("  answers from: " + ", ".join(f"{source} {n:,}" for source, n in counts.items()))
    return counts


# ---------------------------------------------------------------------------
# Full pass: every text, every entry of the three levels
# ---------------------------------------------------------------------------

def full_pass(units: pd.DataFrame, question_sets: dict[str, dict[str, dict]], settings: MappingSettings,
              folder: Path, cap_usd: float | None = None, run: bool = False,
              previous: dict | None = None) -> dict | None:
    """
    Score every text on every entry of the three levels.

    Parameters:
        units: The texts, with activity_id and state.
        question_sets: From taxonomy.build_question_sets.
        settings: The taxonomy's settings.
        folder: This run's own folder, for the spending record.
        cap_usd: The most this pass may cost, as approved. None means not approved.
        run: False prints the quote and makes no calls.
        previous: The previous run's "units", "question_sets" and "scores", to reuse its scores (None: don't).

    Returns:
        None if calls are needed and run is False. Otherwise a dict with:
        "scores": one row per (text, entry), with activity_id, node_id and prob;
        "not_answered": the requests with no answer. Their texts have no scores, which later steps read as 0;
        "counts": how many requests were answered from each source.
    """
    stored, n_stored = [], 0
    with open_session() as session:
        groups = []
        for group, questions in question_sets.items():
            to_ask = units
            if previous is not None and previous["question_sets"].get(group) == questions:
                kept = stored_full_pass(units, questions, previous)
                stored.append(kept)
                has_scores = units[UNIT_ID].isin(kept[UNIT_ID])
                n_stored += int(has_scores.sum())
                to_ask = units[~has_scores]
            name = f"{settings.project} Jev full pass ({settings.question_version}) {group}"
            groups.append(jev_requests(session, to_ask, questions, name))
        step = run_paid_step("full_pass", groups, PRICES[JEV_MODEL], cap_usd, folder, run=run,
                             max_workers=JEV_WORKERS, batch_size=JEV_BATCH_SIZE)
    if step is None:
        return None
    fresh = [answers_to_scores(answers, questions, "node_id")
             for answers, questions in zip(step["answers"], question_sets.values())]
    return {"scores": pd.concat([*stored, *fresh], ignore_index=True), "not_answered": step["failed"],
            "counts": count_sources(n_stored, step)}


def stored_full_pass(units: pd.DataFrame, questions: dict[str, dict], previous: dict) -> pd.DataFrame:
    """The previous run's scores for one set of questions, for texts that are unchanged and fully scored."""
    scores = previous["scores"][[UNIT_ID, "node_id", "prob"]]
    scores = scores[scores["node_id"].isin(list(questions))
                    & scores[UNIT_ID].isin(unchanged_texts(units, previous["units"]))]
    n_scores = scores[UNIT_ID].map(scores.groupby(UNIT_ID).size())
    return scores[n_scores == len(questions)]


# ---------------------------------------------------------------------------
# Deep pass: the deepest entries, under some parents
# ---------------------------------------------------------------------------

def deep_pass_parents(scores: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                      settings: MappingSettings, matched: pd.DataFrame | None = None) -> pd.DataFrame:
    """
    Which parents each text is asked about in the deep pass: one row per (activity_id, node_id).

    Parameters:
        scores: From full_pass.
        nodes, deepest_entries: From taxonomy.load_nodes and load_deepest.
        settings: ``deep_pass_from`` is the score a parent needs. When it is None, ``matched`` decides.
        matched: The texts' matched entries (activity_id, node_id), when only matched parents are asked about.
    """
    if settings.deep_pass_from is None:
        if matched is None:
            raise ValueError("deep_pass_from is None (matched parents only), so the deep pass needs matched=...")
        pairs = matched
    else:
        pairs = scores[scores["prob"] >= settings.deep_pass_from]
    # only checked-level entries that have children
    parents = nodes[nodes["level"] == settings.checked_level]
    parents = parents.merge(deepest_entries[settings.levels].drop_duplicates(), on=settings.levels)["node_id"]
    return pairs.loc[pairs["node_id"].isin(parents), [UNIT_ID, "node_id"]].drop_duplicates().reset_index(drop=True)


def deep_question_sets(nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                       settings: MappingSettings) -> dict[str, dict[str, dict]]:
    """The deepest entries' questions, as ``{parent's node_id: {deepest entry's id: question}}``."""
    parents = nodes.loc[nodes["level"] == settings.checked_level, ["node_id", *settings.levels]]
    children = deepest_entries.merge(parents, on=settings.levels)
    return {parent: {entry_id: yes_no_question(question)
                     for entry_id, question in zip(rows[settings.deepest_id_column], rows["question"])}
            for parent, rows in children.groupby("node_id")}


def deep_pass(units: pd.DataFrame, parents: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
              settings: MappingSettings, folder: Path, cap_usd: float | None = None, run: bool = False,
              previous: dict | None = None) -> dict | None:
    """
    Score the deepest entries under each text's parents, one request per (text, parent).

    Parameters:
        units: The texts, with activity_id and state.
        parents: From deep_pass_parents.
        nodes, deepest_entries: From taxonomy.load_nodes and load_deepest.
        settings, folder, cap_usd, run: As in full_pass.
        previous: The previous run's "units", "question_sets" (from deep_question_sets) and "scores".

    Returns:
        None if calls are needed and run is False. Otherwise a dict as full_pass returns. "scores" has one row
        per (text, deepest entry), with activity_id, the deepest level's id column, prob, the entry's path and
        not_recommended.
    """
    id_column = settings.deepest_id_column
    question_sets = deep_question_sets(nodes, deepest_entries, settings)

    stored = pd.DataFrame(columns=[UNIT_ID, id_column, "prob"])
    to_ask = parents
    if previous is not None:
        stored = stored_deep_pass(units, parents, question_sets, previous, id_column)
        done = stored[[UNIT_ID, "node_id"]].drop_duplicates()
        to_ask = parents.merge(done, on=[UNIT_ID, "node_id"], how="left", indicator=True)
        to_ask = to_ask[to_ask["_merge"] == "left_only"]
        stored = stored[[UNIT_ID, id_column, "prob"]]

    # one request group per parent, since each parent has its own questions
    name_of = nodes.set_index("node_id")["name"]
    asked_parents, groups = [], []
    with open_session() as session:
        for parent, rows in to_ask.merge(units[[UNIT_ID, "state"]], on=UNIT_ID).groupby("node_id"):
            asked_parents.append(parent)
            name = f"{settings.project} Jev deep pass: {name_of[parent]}"
            groups.append(jev_requests(session, rows, question_sets[parent], name))
        step = run_paid_step("deep_pass", groups, PRICES[JEV_MODEL], cap_usd, folder, run=run,
                             max_workers=JEV_WORKERS, batch_size=JEV_BATCH_SIZE)
    if step is None:
        return None
    fresh = [answers_to_scores(answers, question_sets[parent], id_column)
             for answers, parent in zip(step["answers"], asked_parents)]
    # leave out empty parts, so the scores stay numbers
    parts = [part for part in [stored, *fresh] if len(part)]
    scores = pd.concat(parts, ignore_index=True) if parts else stored
    scores = scores.merge(deepest_entries.drop(columns=["Definition", "question"]), on=id_column)
    return {"scores": scores, "not_answered": step["failed"], "counts": count_sources(len(parents) - len(to_ask), step)}


def stored_deep_pass(units: pd.DataFrame, parents: pd.DataFrame, question_sets: dict[str, dict[str, dict]],
                     previous: dict, id_column: str) -> pd.DataFrame:
    """The previous run's scores for (text, parent) pairs whose text and questions are unchanged, with node_id."""
    same_parents = [parent for parent, questions in question_sets.items()
                    if previous["question_sets"].get(parent) == questions]
    parent_of = {entry_id: parent for parent in same_parents for entry_id in question_sets[parent]}

    scores = previous["scores"][[UNIT_ID, id_column, "prob"]]
    scores = scores.assign(node_id=scores[id_column].map(parent_of))
    scores = scores[scores["node_id"].notna() & scores[UNIT_ID].isin(unchanged_texts(units, previous["units"]))]
    scores = scores.merge(parents[[UNIT_ID, "node_id"]], on=[UNIT_ID, "node_id"])
    # a pair counts only when every one of the parent's children has a score
    n_scores = scores.groupby([UNIT_ID, "node_id"])["prob"].transform("size")
    n_questions = scores["node_id"].map({parent: len(question_sets[parent]) for parent in same_parents})
    return scores[n_scores == n_questions]
