"""
Topics: the subjects of stopped work, grouped and named (paid)
==============================================================

The extraction writes a short subject for each line of work ("river cleanup", "waterway litter"). Report 4 looks
for likely missing entries among the lines that stop above the checked level (stopped_work.py). Counted as
written, the subjects are too varied to add up, so ``make_topics`` groups them:

1. Embed every subject (paid for subjects the shared embedding cache doesn't have).
2. Within each middle-level entry, link each subject to its most similar ones and cut the network into groups
   (Leiden, from tag2network). A subject in a group that is too small stays alone. No paid calls.
3. Name each group that has enough organizations: about one call per middle-level entry (paid).

It prints a quote. Under $1 it then runs without approval; above that it needs ``run=True`` and an approved cap.
A run of 16,868 organizations cost about a cent. An update run makes its topics at the end (run_mapping.py).

Writes in the run's folder, under subject_topics/: quote.json, topics.parquet (one row per middle entry and subject),
topic_vectors.parquet (each topic's mean embedding) and run.json. Report 4 reads them.

Moved from oneearth/jev/solutions/subject_topics.py.
"""

import json
import math
import random
import re
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import tiktoken
from pydantic import BaseModel

from vdl_tools.shared_tools.taxonomy_mapping.engine.paid_steps import (
    PRICES,
    SMALL_STEP_USD,
    RequestGroup,
    is_small,
    open_session,
    run_paid_step,
    stop_unless_approved,
    token_cost,
)
from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.stopped_work import load_stopped_work, subject_key
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

TOPICS_FOLDER = "subject_topics"
EMBED_MODEL = "text-embedding-3-small"
EMBED_PRICE = 0.02                       # dollars per million tokens (OpenAI's list price)
NAME_MODEL = "anthropic/claude-haiku-5.5"
NAME_OUTPUT_TOKENS = 40                  # output tokens expected per named group

MIN_GROUP_SIZE = 3                       # the fewest subjects that make a group
MAX_GROUP_SUBJECTS = 30                  # a group with more subjects than this is cut again
LEIDEN_RESOLUTION = [1.0, 1.0, 1.0]      # one value per round of cutting; the first is the coarse cut
LINKS_PER_SUBJECT = 6                    # links per subject in the similarity network
SEED = 2026                              # the grouping draws random numbers; fixed, a re-run finds the same groups
MIN_TOPIC_ORGS = 10                      # a group needs this many organizations to be named (and listed in Report 4)
MAX_SUBJECTS_SHOWN = 15                  # subjects of a group sent to be named
GROUPS_PER_CALL = 40                     # more groups than this are split over calls, to stay within the output cap


class TopicName(BaseModel):
    """One group's name."""
    group_id: str
    name: str


class TopicNames(BaseModel):
    """The answer to one naming call."""
    topics: list[TopicName]


# ---------------------------------------------------------------------------
# The quote (no paid calls)
# ---------------------------------------------------------------------------

def cached_subjects(subjects: list[str]) -> set[str]:
    """The subjects the shared embedding cache already holds. Reads the database only."""
    from vdl_tools.shared_tools.database_cache.database_models.embedding import Embedding
    subject_of = {Embedding.create_text_id(subject): subject for subject in subjects}
    ids, found = list(subject_of), set()
    with open_session() as session:
        for start in range(0, len(ids), 5000):
            rows = (session.query(Embedding.text_id)
                    .filter(Embedding.model_name == EMBED_MODEL, Embedding.text_id.in_(ids[start:start + 5000]),
                            Embedding.num_errors.is_(None)).all())
            found |= {subject_of[row.text_id] for row in rows}
    return found


def make_quote(all_subjects: list[str], lines: pd.DataFrame, cached: set[str], settings: MappingSettings) -> dict:
    """
    What the topics may cost.

    The naming calls depend on the groups, which need the embeddings first. So they are quoted at the most they can
    be: one group for every ``MIN_GROUP_SIZE`` subjects, and every subject sent.
    """
    def tokens(text):
        return len(encoding.encode(text))
    encoding = tiktoken.get_encoding("cl100k_base")
    embed_tokens = sum(tokens(subject) for subject in all_subjects)
    new_tokens = sum(tokens(subject) for subject in all_subjects if subject not in cached)

    calls, input_tokens, output_tokens = 0, 0, 0
    middle_entries = lines.groupby(settings.levels[:2])["subject_key"].unique()
    for (_, middle), subjects in middle_entries.items():
        most_groups = len(subjects) // MIN_GROUP_SIZE
        n_calls = math.ceil(most_groups / GROUPS_PER_CALL)
        if n_calls == 0:
            continue
        calls += n_calls
        # each call repeats the instructions and the heading; each group has an id
        input_tokens += n_calls * (tokens(settings.topic_instructions) + tokens(f"Category: {middle}\n\nGroups:\n"))
        input_tokens += sum(tokens(subject) + 2 for subject in subjects) + 6 * most_groups
        output_tokens += NAME_OUTPUT_TOKENS * most_groups
    naming_usd = token_cost(PRICES[NAME_MODEL], plain_input=input_tokens, output=output_tokens)
    return {"quote_date": date.today().isoformat(), "embed_model": EMBED_MODEL, "name_model": NAME_MODEL,
            "n_subjects": len(all_subjects), "n_cached": len(cached), "embed_tokens": embed_tokens,
            "embed_usd_expected": round(new_tokens * EMBED_PRICE / 1e6, 4),
            "n_stopped_subjects": int(lines["subject_key"].nunique()), "n_stopped_orgs": int(lines["uid"].nunique()),
            "naming_calls_at_most": calls, "naming_usd_at_most": round(naming_usd, 4)}


# ---------------------------------------------------------------------------
# Groups and names
# ---------------------------------------------------------------------------

def embed(subjects: list[str]) -> dict[str, np.ndarray]:
    """Each subject's embedding. PAID for subjects not in the shared cache."""
    from vdl_tools.shared_tools.embed_texts_with_cache import embed_texts_with_cache
    found = embed_texts_with_cache([(subject, subject) for subject in subjects], return_flat=False,
                                   embedding_model=EMBED_MODEL)
    return {subject: np.asarray(vector, dtype=np.float32) for subject, vector in found.items()}


def group_subjects(subjects: list[str], vectors: dict[str, np.ndarray]) -> list[int]:
    """The group number of each of one middle entry's subjects; -1 for a subject in a group that is too small."""
    from vdl_tools.tag2network.Network.BuildNetwork import BuildEmbeddingNWParams, buildSimilarityNetwork
    from vdl_tools.tag2network.Network.ClusteringParams import ClusteringParams
    if len(subjects) < MIN_GROUP_SIZE:
        return [-1] * len(subjects)
    # how alike every two subjects are (cosine)
    matrix = np.vstack([vectors[subject] for subject in subjects])
    matrix = matrix / np.linalg.norm(matrix, axis=1, keepdims=True)
    alike = matrix @ matrix.T
    np.fill_diagonal(alike, 0)
    random.seed(SEED)
    # each round after the first cuts only the groups with more than MAX_GROUP_SUBJECTS subjects
    params = BuildEmbeddingNWParams(
        linksPer=LINKS_PER_SUBJECT, uid="uid", textcol="Summary", layout_params=None,
        clus_params=ClusteringParams(method="leiden", resolution=LEIDEN_RESOLUTION,
                                     min_clus_size=MAX_GROUP_SUBJECTS + 1))
    grouped, _, rounds = buildSimilarityNetwork(pd.DataFrame({"uid": subjects, "Summary": subjects}), alike, params)
    last_round = grouped.set_index("uid")[rounds[-1]].reindex(subjects)
    sizes = last_round.value_counts()
    number_of = {group: i for i, group in enumerate(sizes.index[sizes >= MIN_GROUP_SIZE])}
    return [number_of.get(group, -1) for group in last_round]


def naming_requests(topics: pd.DataFrame, lines: pd.DataFrame, settings: MappingSettings) -> list[tuple[str, str]]:
    """The naming requests: for each middle entry, its groups with enough organizations and their most common subjects."""
    middle = settings.levels[1]
    orgs = lines.groupby([middle, "subject_key"])["uid"].nunique().rename("orgs").reset_index()
    grouped = topics[topics["group"] >= 0].merge(orgs, on=[middle, "subject_key"])
    requests = []
    for middle_name, entry_groups in grouped.groupby(middle):
        entry_lines = lines[lines[middle] == middle_name]
        blocks = []
        for group_id, group in entry_groups.groupby("group_id"):
            if entry_lines.loc[entry_lines["subject_key"].isin(group["subject_key"]), "uid"].nunique() >= MIN_TOPIC_ORGS:
                shown = group.sort_values("orgs", ascending=False)["subject_key"].head(MAX_SUBJECTS_SHOWN)
                blocks.append(f"[{group_id}] " + "; ".join(shown))
        for part, start in enumerate(range(0, len(blocks), GROUPS_PER_CALL)):
            given_id = f"T::{middle_name}" + (f"#{part + 1}" if len(blocks) > GROUPS_PER_CALL else "")
            requests.append((given_id, f"Category: {middle_name}\n\nGroups:\n"
                             + "\n".join(blocks[start:start + GROUPS_PER_CALL])))
    return requests


def group_ids(request: str) -> set[str]:
    """The ids of the groups in one naming request."""
    return set(re.findall(r"^\[(\w+)\]", request, flags=re.MULTILINE))


def read_names(requests: list[tuple[str, str]], answers: dict[str, dict]) -> dict[str, str]:
    """Each group's name, only for groups the call was asked about."""
    names = {}
    for given_id, request in requests:
        text = answers.get(given_id, {}).get("response_text")
        answer = json.loads(text) if isinstance(text, str) else (text or {})
        asked = group_ids(request)
        names |= {item["group_id"]: item["name"] for item in answer.get("topics", []) if item["group_id"] in asked}
    return names


def topic_vectors(topics: pd.DataFrame, vectors: dict[str, np.ndarray], settings: MappingSettings) -> pd.DataFrame:
    """Each topic's mean embedding, scaled to length 1. Report 4 uses them to merge topics that say the same."""
    middle, rows = settings.levels[1], []
    for (middle_name, topic), group in topics.dropna(subset=["topic"]).groupby([middle, "topic"]):
        mean = np.mean([vectors[subject] for subject in group["subject_key"]], axis=0)
        rows.append({middle: middle_name, "topic": topic, "vector": (mean / np.linalg.norm(mean)).tolist()})
    return pd.DataFrame(rows, columns=[middle, "topic", "vector"])


# ---------------------------------------------------------------------------
# The step
# ---------------------------------------------------------------------------

def make_topics(folder: Path, settings: MappingSettings, cap_usd: float | None = None, run: bool = False) -> bool:
    """
    Group and name the subjects of one run's stopped work.

    Parameters:
        folder: The run's folder, with its export.
        settings: The taxonomy's settings.
        cap_usd: The most this may cost, as approved. None means not approved: it runs only if it is under $1.
        run: False prints the quote and makes no paid calls, except for a small step without a cap.

    Returns:
        True when the topics are written; False when paid calls are needed first.
    """
    out_folder = Path(folder) / TOPICS_FOLDER
    out_folder.mkdir(exist_ok=True)
    work = load_stopped_work(folder, settings)
    lines, (top, middle, _) = work["topic_lines"], settings.levels
    # every subject of the run is embedded, not only the stopped ones, so the cache serves other uses too
    all_subjects = sorted(work["units"]["subject"].dropna().map(subject_key).unique())
    quote = make_quote(all_subjects, lines, cached_subjects(all_subjects), settings)
    (out_folder / "quote.json").write_text(json.dumps(quote, indent=2))
    embed_usd, naming_usd = quote["embed_usd_expected"], quote["naming_usd_at_most"]
    print(f"Topics: embed {quote['n_subjects']:,} subjects, {quote['n_cached']:,} of them already stored "
          f"(${embed_usd:.4f}); then at most {quote['naming_calls_at_most']} naming calls (at most ${naming_usd:.4f})")

    # one approval covers both parts, the embeddings and the names
    if is_small(embed_usd + naming_usd, 0, cap_usd):
        run, cap_usd = True, SMALL_STEP_USD
    if quote["n_cached"] < quote["n_subjects"]:
        if not run:
            print("  No calls made. The embeddings come first, so run again with an approved cap.")
            return False
        stop_unless_approved("subject topics", embed_usd + naming_usd, 0, cap_usd, margin=1)
    vectors = embed(all_subjects)

    # the group ids carry the middle entry's number, so two entries never share one
    rows = []
    for number, ((top_name, middle_name), entry_lines) in enumerate(lines.groupby([top, middle])):
        subjects = sorted(entry_lines["subject_key"].unique())
        for subject, group in zip(subjects, group_subjects(subjects, vectors)):
            rows.append({top: top_name, middle: middle_name, "subject_key": subject, "group": group,
                         "group_id": f"C{number:02d}G{group}" if group >= 0 else None})
    topics = pd.DataFrame(rows, columns=[top, middle, "subject_key", "group", "group_id"])
    requests = naming_requests(topics, lines, settings)

    from vdl_tools.shared_tools.openai.prompt_response_cache_sql import PromptResponseCacheSQL
    with open_session() as session:
        cache = PromptResponseCacheSQL(session, prompt_str=settings.topic_instructions, model=NAME_MODEL,
                                       prompt_name=f"{settings.project} subject topics", api_backend="vercel",
                                       filter_by_model=True)
        each_usd = naming_usd / max(quote["naming_calls_at_most"], 1)
        group = RequestGroup(cache, requests, {given_id: each_usd for given_id, _ in requests},
                             {"text_format": TopicNames, "max_output_tokens": 4000})
        naming_cap = None if cap_usd is None else cap_usd - embed_usd
        step = run_paid_step("subject_topics", [group], PRICES[NAME_MODEL], naming_cap, folder, run=run, margin=1)
    if step is None:
        return False

    names = read_names(requests, step["answers"][0])
    topics["topic"] = topics["group_id"].map(names)
    unnamed = sorted(set().union(*(group_ids(request) for _, request in requests)) - set(names))
    if unnamed:
        print(f"  WARNING: {len(unnamed)} groups came back without a name: {unnamed[:10]}")
    topics.to_parquet(out_folder / "topics.parquet", index=False)
    topic_vectors(topics, vectors, settings).to_parquet(out_folder / "topic_vectors.parquet", index=False)
    (out_folder / "run.json").write_text(json.dumps({
        "run_date": date.today().isoformat(), "embed_model": EMBED_MODEL, "name_model": NAME_MODEL,
        "leiden_resolution": LEIDEN_RESOLUTION, "links_per_subject": LINKS_PER_SUBJECT, "min_group_size": MIN_GROUP_SIZE,
        "max_group_subjects": MAX_GROUP_SUBJECTS, "min_topic_orgs": MIN_TOPIC_ORGS, "embed_usd": embed_usd,
        "naming_usd": step["record"]["spent_usd"], "n_naming_calls": len(requests), "n_named": len(names)}, indent=2))
    print(f"  {len(names):,} topics named, from {len(topics):,} subjects")
    return True
