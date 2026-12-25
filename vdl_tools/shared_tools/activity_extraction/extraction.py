"""
Activity extraction engine: cached website text -> structured activity profile.
===============================================================================

One cached LLM call per organization turns the scraped pages for its website into a
profile: a prose summary plus a list of the organization's distinct activities, each
carrying plain-language evidence fields.

What the profile asks for is set by an ``ExtractionPrompt``: the instructions, the
Pydantic response schema, and the labels used to render it. ``general.py`` holds the
prompts in use (v1, v2, and v2 on DeepSeek); the engine does not depend on them.

Schema contract
---------------
An extraction prompt's ``response_model`` must have ``summary: str``, ``coverage: str`` and
``activities: list[<model>]``, where each activity model has ``activity: str``,
``evidence: str`` and ``certainty: str``. Every other field is free, and is rendered and
exported in the order the model declares it.

Entry points
------------
``load_website_texts(urls)``
    Website text per URL through the shared scraper, junk sites excluded.
``build_inputs(orgs, prompt, website_texts)``
    Assembles the (cache key, prompt text) pairs from text keyed by organization ID.
``run_extraction_prompt(given_ids_texts, prompt, ...)``
    The cached model call, through the shared ``InstructorPRC`` cache.
``render_profile(profile, prompt)``
    Renders a profile as human-readable Description text.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from time import perf_counter

from pydantic import BaseModel

from vdl_tools.shared_tools.tools.logger import logger

# The scraper combines a site's pages up to the summarization model's context window,
# which on a site like nature.org (39 pages, 9.5M chars) is far more than extraction
# needs: a profile needs breadth across pages, not the whole of any one of them.
MAX_PROMPT_CHARS = 300_000

# Activity fields rendered specially rather than as "Label: value" lines
_ACTIVITY_SPECIAL = ("activity", "evidence", "certainty")
# Profile fields that are not org-level evidence lines
_PROFILE_SPECIAL = ("summary", "activities", "coverage")


@dataclass(frozen=True)
class ExtractionPrompt:
    """What to extract: instructions, response schema, cache identity, render labels.

    ``prompt_name`` labels the cache prompt; the cache identity itself is the prompt
    text plus ``response_model``'s JSON schema (see ``InstructorPRC``). ``org_labels``
    maps org-level profile fields to the labels used in the rendered Description;
    fields not listed are labelled from their names. ``api_backend`` says where the
    model is served ("openai", or "baseten" for open-weight models), and
    ``max_output_tokens`` caps each response (None sends no cap).
    """

    text: str
    prompt_name: str
    response_model: type[BaseModel]
    model: str
    reasoning: dict | None = None
    org_labels: dict[str, str] = field(default_factory=dict)
    api_backend: str = "openai"
    max_output_tokens: int | None = None

    @property
    def activity_model(self) -> type[BaseModel]:
        """The Pydantic model of one activity entry."""
        return self.response_model.model_fields["activities"].annotation.__args__[0]

    def org_fields(self) -> list[str]:
        """Org-level evidence fields of the profile, in schema order."""
        return [f for f in self.response_model.model_fields if f not in _PROFILE_SPECIAL]


@dataclass
class OrgInput:
    """One organization to extract activities for."""

    uid: str
    name: str
    url: str | None = None


def _label(field_name: str) -> str:
    """'who_carries_it_out' -> 'Who carries it out'."""
    text = field_name.replace("_", " ")
    return text[:1].upper() + text[1:]


def clean_evidence(text: str) -> str:
    """Strip quote characters the model wrapped around the evidence phrase."""
    return str(text).strip().strip("“”‘’\"'").strip()


def _activity_block(index: int, activity: BaseModel) -> str:
    """One numbered activity: name, a line per evidence field, then the quote."""
    lines = [f"{index}. {activity.activity}"]
    lines += [
        f"   {_label(name)}: {getattr(activity, name)}"
        for name in type(activity).model_fields
        if name not in _ACTIVITY_SPECIAL
    ]
    lines.append(
        f"   Evidence: “{clean_evidence(activity.evidence)}” (certainty: {activity.certainty})"
    )
    return "\n".join(lines)


def render_profile(profile: BaseModel, prompt: ExtractionPrompt) -> str:
    """Render a profile as the org's Description text."""
    parts = [profile.summary, "", "Activities:"]
    parts += [_activity_block(i, a) for i, a in enumerate(profile.activities, start=1)]
    parts.append("")
    parts += [
        f"{prompt.org_labels.get(f, _label(f))}: {getattr(profile, f)}" for f in prompt.org_fields()
    ]
    parts.append(f"Source coverage: {profile.coverage}")
    return "\n".join(parts)


def load_website_texts(urls: list[str]) -> dict[str, str]:
    """Website text per URL through the shared scraper, junk sites excluded.

    ``scrape_websites_psql`` serves the pages already in the SQL scrape cache and
    scrapes only what is missing, and returns each site's pages combined into one
    prompt-ready text (``URL:`` / ``TEXT:`` blocks separated by ``----``). Sites whose
    text is parked, blocked, a not-found screen, garbled, dead or empty are left
    out, using the same verdicts the website summarizer applies.

    Parameters
    ----------
    urls : list[str]
        Organization website URLs; blanks and duplicates are ignored.

    Returns
    -------
    dict[str, str]
        ``url -> combined text`` for every URL with usable text.
    """
    started = perf_counter()
    logger.info("Loading website text for %d URLs through the scrape cache; missing sites may be scraped", len(urls))
    from vdl_tools.scrape_enrich.scraper.scrape_websites import scrape_websites_psql
    from vdl_tools.scrape_enrich.url_keys import extract_website_name
    from vdl_tools.shared_tools.web_summarization.website_summarization_psql import (
        is_summarizable,
    )

    urls = [u for u in dict.fromkeys(urls) if u and str(u).strip()]
    if not urls:
        return {}
    combined = scrape_websites_psql(urls)
    logger.info("Website scrape/cache read returned %d sites in %.1fs; filtering unusable text", len(combined), perf_counter() - started)
    rows = {row["cleaned_home_key"]: row for row in combined.to_dict("records")} if len(combined) else {}
    texts = {}
    for url in urls:
        row = rows.get(extract_website_name(url))
        if row and is_summarizable(row["combined_text"], row.get("num_errors") or 0):
            texts[url] = row["combined_text"]
    logger.info("Website text ready: %d/%d URLs usable in %.1fs", len(texts), len(urls), perf_counter() - started)
    return texts


def build_inputs(
    orgs: list[OrgInput],
    prompt: ExtractionPrompt,
    website_texts: dict[str, str],
) -> tuple[list[tuple[str, str]], dict[str, dict]]:
    """Assemble the (cache key, prompt text) pairs and per-org provenance.

    An organization without usable website text is skipped and reported; it is never
    back-filled from a description or other stale text.

    Parameters
    ----------
    orgs : list[OrgInput]
    prompt : ExtractionPrompt
    website_texts : dict
        ``organization ID -> text``; an organization absent from it has no usable text.

    Returns
    -------
    tuple[list[tuple[str, str]], dict[str, dict]]
        ``given_ids_texts`` as ``(uid, text)`` pairs, and ``meta[uid]`` with ``uid``,
        ``name``, ``url`` and ``text_chars``.
    """
    given_ids_texts: list[tuple[str, str]] = []
    meta: dict[str, dict] = {}
    for org in orgs:
        text = website_texts.get(org.uid)
        if not text:
            logger.warning("No usable website text for %s (%s); skipped", org.name, org.uid)
            continue
        text = text[:MAX_PROMPT_CHARS]
        given_ids_texts.append((org.uid, f"ORGANIZATION: {org.name}\n\n{text}"))
        meta[org.uid] = {
            "uid": org.uid,
            "name": org.name,
            "url": org.url,
            "text_chars": len(text),
        }
    logger.info("Extraction inputs ready: %d/%d organizations have website text", len(given_ids_texts), len(orgs))
    return given_ids_texts, meta


def run_extraction_prompt(
    given_ids_texts: list[tuple[str, str]],
    prompt: ExtractionPrompt,
    *,
    max_workers: int = 20,
    read_from_cache: bool = True,
    write_to_cache: bool = True,
    n_per_commit: int = 200,
) -> dict[str, BaseModel]:
    """Run one extraction prompt over many inputs through the shared structured cache.

    Parameters
    ----------
    given_ids_texts : list[tuple[str, str]]
        (cache key, prompt input text) pairs from `build_inputs`.
    prompt : ExtractionPrompt
        Supplies the prompt text, cache prompt name, response schema, model and
        reasoning effort.
    max_workers : int
        Parallel API calls.
    read_from_cache, write_to_cache : bool
        Cache behaviour, as for `InstructorPRC.bulk_get_cache_or_run`.
    n_per_commit : int
        Rows per database commit.

    Returns
    -------
    dict[str, BaseModel]
        cache key -> parsed ``prompt.response_model``. Inputs whose request failed are
        absent; `extract_frame` records them as ``request_failed``. A rerun tries them
        again until they have failed 3 times.
    """
    started = perf_counter()
    logger.info("Opening extraction prompt cache for %d organizations (model=%s, workers=%d, read_cache=%s)", len(given_ids_texts), prompt.model, max_workers, read_from_cache)
    from vdl_tools.shared_tools.database_cache.database_utils import get_session
    from vdl_tools.shared_tools.openai.prompt_response_cache_instructor import InstructorPRC

    if not given_ids_texts:
        return {}
    api_kwargs = {"reasoning": prompt.reasoning} if prompt.reasoning else {}
    # Only sent when set, so existing OpenAI requests (and their cache keys) are unchanged
    if prompt.max_output_tokens:
        api_kwargs["max_output_tokens"] = prompt.max_output_tokens
    with get_session() as session:
        cache = InstructorPRC(
            session=session,
            prompt_str=prompt.text,
            prompt_name=prompt.prompt_name,
            response_model=prompt.response_model,
            model=prompt.model,
            # Model identity is part of the key: a different model must never replay
            # another model's cached answers as its own.
            filter_by_model=True,
            api_backend=prompt.api_backend,
        )
        logger.info("Reading cached extraction responses and requesting misses")
        profiles = cache.bulk_get_parsed(
            given_ids_texts,
            read_from_cache=read_from_cache,
            write_to_cache=write_to_cache,
            n_per_commit=n_per_commit,
            max_workers=max_workers,
            # Each rerun tries a failed organization again until it has failed 3 times. The
            # cache's default of 1 would skip it on every rerun, with no warning.
            max_errors=3,
            **api_kwargs,
        )
        logger.info("Extraction prompt cache/model calls complete: %d/%d profiles in %.1fs", len(profiles), len(given_ids_texts), perf_counter() - started)
        return profiles
