"""
The band checker: a second model reads the pairs Jev is unsure about
====================================================================

For each text, the checker (a Claude model) gets the checked-level entries that Jev scored inside the band,
with their definitions, and answers yes or not for each. The match rule uses only its yes answers.

A text's answers come from the first of these that has them:

1. the previous run's stored answers, when the request and the instructions are the same;
2. the prompt cache;
3. a paid call, inside the approved cap (paid_steps.py). Without ``run=True`` no call is made.

The stored answers come first because the cache keeps one answer per request id. A later test that used
the same ids replaced 477 of One Earth's December 2026 answers there.

Moved from the full stage of oneearth/jev/solutions/band_checker.py. The instructions stay in each project.
"""

import hashlib
import json
from pathlib import Path
from typing import Literal

import pandas as pd
from pydantic import BaseModel

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.jev_scoring import count_sources
from vdl_tools.shared_tools.taxonomy_mapping.engine.paid_steps import (
    PRICES,
    RequestGroup,
    open_session,
    run_paid_step,
    token_cost,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

CHECKER_WORKERS = 24

# A request's id is this plus the text's id. It is part of the cache's key, so changing it means paying again.
# A test that asks something else about the same texts needs its own prefix, or it replaces these answers.
REQUEST_PREFIX = "C::"

# Added to an entry's definition when its children are given as "examples"; the instructions say how they count
CHILDREN_AS_EXAMPLES = "Examples of the work it covers: {examples}."

# For the quote: characters per token for Claude, and output tokens per call plus per listed entry
# (measured on 2,272 of One Earth's calls, 2026-12-16)
CHARS_PER_TOKEN = 3.0
OUTPUT_TOKENS_PER_CALL = 102
OUTPUT_TOKENS_PER_ENTRY = 54

# Asks the Vercel gateway to use Claude's prompt cache, so the instructions cost less after the first call
GATEWAY_CACHING = {"providerOptions": {"gateway": {"caching": "auto"}}}


class CheckAnswer(BaseModel):
    """The checker's answer about one listed entry. ``missing`` (what a yes would need) comes first on purpose."""

    entry_id: str
    missing: Literal["text", "definition", "nothing"]
    answer: Literal["yes", "partly_general", "partly_specific", "partly_adjacent", "no"]
    difficult: bool
    reason: str


class CheckAnswers(BaseModel):
    """One call's answers, plus the text's quality, a better entry off the list and a missing one (or "")."""

    entries: list[CheckAnswer]
    text_quality: Literal["specific", "generic", "about_something_else", "too_thin"]
    better_id: str
    missing_entry: str


# ---------------------------------------------------------------------------
# What the checker is sent
# ---------------------------------------------------------------------------

def full_instructions(nodes: pd.DataFrame, settings: MappingSettings) -> str:
    """The fixed first part of every call: the project's instructions, then every checked-level entry's name."""
    entries = nodes[nodes["level"] == settings.checked_level]
    lines = []
    for parents, group in entries.groupby(settings.levels[:-1], sort=False):
        lines.append("\n" + " > ".join(parents))
        lines += [f"- [{node_id}] {name}" for node_id, name in zip(group["node_id"], group["name"])]
    return settings.checker_instructions + "\n".join(lines).lstrip("\n") + "\n"


def listed_entries(scores: pd.DataFrame, nodes: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """The (text, entry) pairs inside the band, with Jev's prob. Each text's entries are in taxonomy order."""
    low, high = settings.check_band
    checked = nodes.loc[nodes["level"] == settings.checked_level, "node_id"]
    listed = scores.loc[scores["node_id"].isin(checked) & (scores["prob"] >= low) & (scores["prob"] < high),
                        [UNIT_ID, "node_id", "prob"]]
    position = {node_id: i for i, node_id in enumerate(nodes["node_id"])}
    listed = listed.assign(position=listed["node_id"].map(position)).sort_values([UNIT_ID, "position"])
    return listed.drop(columns="position").reset_index(drop=True)


def entry_texts(nodes: pd.DataFrame, deepest_entries: pd.DataFrame, settings: MappingSettings) -> dict[str, str]:
    """How a request shows each checked-level entry: id, path, definition and, if the settings say so, children."""
    choice = settings.children_in_question["checker"]
    if choice == "complete list":
        raise NotImplementedError("The checker's wording for children as a complete list has not been written yet")
    children = deepest_entries.groupby(settings.levels, sort=False)[settings.deepest_level].apply("; ".join)

    texts = {}
    for _, node in nodes[nodes["level"] == settings.checked_level].iterrows():
        path = tuple(node[settings.levels])
        text = f"[{node['node_id']}] {' > '.join(path)}\nDefinition: {node['Definition']}"
        if choice == "examples" and path in children.index:
            text += " " + CHILDREN_AS_EXAMPLES.format(examples=children[path])
        texts[node["node_id"]] = text
    return texts


def build_requests(units: pd.DataFrame, listed: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                   settings: MappingSettings) -> dict[str, str]:
    """The request about each text with a listed entry, as ``{activity_id: request}``."""
    entries = listed["node_id"].map(entry_texts(nodes, deepest_entries, settings))
    entries_of = entries.groupby(listed[UNIT_ID], sort=False).agg("\n\n".join)
    texts = units.set_index(UNIT_ID).loc[entries_of.index]
    return {unit_id: f"{settings.text_headings[kind]}:\n{state}\n\nEntries to answer about:\n\n{entry_list}"
            for unit_id, kind, state, entry_list in zip(texts.index, texts["unit_kind"], texts["state"], entries_of)}


# ---------------------------------------------------------------------------
# Fingerprints: how a later run knows that it asks the same thing
# ---------------------------------------------------------------------------

def fingerprint(text: str) -> str:
    """A short code for a text; two different texts get different codes."""
    return hashlib.sha256(text.encode()).hexdigest()


def checker_fingerprint(nodes: pd.DataFrame, settings: MappingSettings) -> str:
    """A code for everything that is the same in every call: model, options and instructions."""
    return fingerprint(json.dumps([settings.checker_model, settings.checker_effort, settings.checker_max_output_tokens,
                                   full_instructions(nodes, settings)]))


def reusable_texts(requests: dict[str, str], checker: str, previous: dict) -> set[str]:
    """Texts whose stored answers can be used again: same checker, same request, and the call was answered."""
    if previous["checker"] != checker:
        return set()
    checks = previous["checks"]
    answered = set(checks.loc[checks["answered"], UNIT_ID])
    return {unit_id for unit_id, request in requests.items()
            if unit_id in answered and previous["requests"].get(unit_id) == fingerprint(request)}


# ---------------------------------------------------------------------------
# Calls and answers
# ---------------------------------------------------------------------------

def checker_cache(session, instructions: str, settings: MappingSettings):
    """The prompt cache for these instructions and this model. The name is only a label."""
    from vdl_tools.shared_tools.openai.prompt_response_cache_sql import PromptResponseCacheSQL
    return PromptResponseCacheSQL(session, prompt_str=instructions, model=settings.checker_model,
                                  prompt_name=f"{settings.project} band checker {settings.checker_version}",
                                  api_backend="vercel", filter_by_model=True)


def quoted_dollars(requests: dict[str, str], listed: pd.DataFrame, instructions: str, price: dict) -> dict[str, float]:
    """
    What each call is expected to cost.

    The first call writes the instructions to the model's prompt cache and the others read them. The
    gateway writes every request to it as well, so the requests are priced as cache writes.
    """
    fixed = len(instructions) / CHARS_PER_TOKEN
    n_listed = listed.groupby(UNIT_ID).size()
    dollars = {unit_id: token_cost(price, cache_read=fixed, cache_write=len(request) / CHARS_PER_TOKEN,
                                   output=OUTPUT_TOKENS_PER_CALL + OUTPUT_TOKENS_PER_ENTRY * n_listed[unit_id])
               for unit_id, request in requests.items()}
    if requests:
        first = next(iter(requests))
        dollars[first] += token_cost(price, cache_write=fixed) - token_cost(price, cache_read=fixed)
    return dollars


def read_answers(responses: dict[str, dict]) -> pd.DataFrame:
    """One row per (text, entry) the checker answered about. ``responses`` is by request id."""
    columns = [UNIT_ID, *CheckAnswer.model_fields, "text_quality", "better_id", "missing_entry"]
    rows = []
    for request_id, response in responses.items():
        if not (response["response_text"] or "").strip():
            continue        # an empty response (a refusal): no answers
        call = CheckAnswers.model_validate_json(response["response_text"])
        for entry in call.entries:
            rows.append({UNIT_ID: request_id.removeprefix(REQUEST_PREFIX), **entry.model_dump(),
                         "text_quality": call.text_quality, "better_id": call.better_id,
                         "missing_entry": call.missing_entry})
    answers = pd.DataFrame(rows, columns=columns).rename(columns={"entry_id": "node_id"})
    return answers.drop_duplicates([UNIT_ID, "node_id"])


def run_checker(units: pd.DataFrame, scores: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                settings: MappingSettings, folder: Path, cap_usd: float | None = None, run: bool = False,
                previous: dict | None = None) -> dict | None:
    """
    Get the checker's answer on every pair inside the band.

    Parameters:
        units: The texts, with activity_id, unit_kind and state.
        scores: From jev_scoring.full_pass.
        nodes, deepest_entries: From taxonomy.load_nodes and load_deepest.
        settings: The taxonomy's settings.
        folder: This run's own folder, for the spending record.
        cap_usd: The most the checker may cost, as approved. None means not approved.
        run: False prints the quote and makes no calls.
        previous: The previous run's "checks", "requests" and "checker" (as returned here), to reuse its
            answers (None: don't).

    Returns:
        None if calls are needed and run is False. Otherwise a dict with:
        "checks": one row per listed pair, with activity_id, node_id, prob, the checker's fields and answered.
            Where answered is False (no answer, or the checker skipped the entry), answer is "no";
        "requests": activity_id -> the request's fingerprint;
        "checker": the fingerprint of the model and its instructions;
        "not_answered": the requests with no answer;
        "counts": how many requests were answered from each source.
    """
    instructions = full_instructions(nodes, settings)
    checker = checker_fingerprint(nodes, settings)
    listed = listed_entries(scores, nodes, settings)
    requests = build_requests(units, listed, nodes, deepest_entries, settings)

    # the previous run's answers, where the same thing was asked
    reused = reusable_texts(requests, checker, previous) if previous is not None else set()
    to_ask = {unit_id: request for unit_id, request in requests.items() if unit_id not in reused}

    price = PRICES[settings.checker_model]
    dollars = quoted_dollars(to_ask, listed, instructions, price)
    options = {"text_format": CheckAnswers, "reasoning": {"effort": settings.checker_effort},
               "max_output_tokens": settings.checker_max_output_tokens, "extra_body": GATEWAY_CACHING}
    with open_session() as session:
        group = RequestGroup(cache=checker_cache(session, instructions, settings),
                             requests=[(REQUEST_PREFIX + unit_id, request) for unit_id, request in to_ask.items()],
                             quoted_usd={REQUEST_PREFIX + unit_id: usd for unit_id, usd in dollars.items()},
                             call_kwargs=options)
        step = run_paid_step("checker", [group], price, cap_usd, folder, run=run, max_workers=CHECKER_WORKERS,
                             warm_up=True)
    if step is None:
        return None

    answers = read_answers(step["answers"][0])
    if reused:
        old = previous["checks"]
        old = old.loc[old["answered"] & old[UNIT_ID].isin(reused), list(answers.columns)]
        answers = pd.concat([old, answers], ignore_index=True) if len(answers) else old
    # keep only answers about listed entries; a listed entry without one counts as no
    checks = listed.merge(answers, on=[UNIT_ID, "node_id"], how="left")
    checks["answered"] = checks["answer"].notna()
    checks["answer"] = checks["answer"].fillna("no")
    return {"checks": checks, "requests": {unit_id: fingerprint(request) for unit_id, request in requests.items()},
            "checker": checker, "not_answered": step["failed"], "counts": count_sources(len(reused), step)}
