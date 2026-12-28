"""
Extract the lines of work of new organizations
==============================================

An update run starts from the extraction of the run before it. This step reads the organizations that are
in neither, adds their lines of work, and saves the combined extraction in the run's folder, for the next
run to start from. A project's first extraction starts from none.

1. Each organization's website text goes to the model. One without any stored website text sends its description.
2. A website that gave no lines of work, or shows another organization, is replaced by the description.

Organizations of the previous run are not read again, even if their website has changed.

It doesn't scrape: scrape new organizations' websites first. The printed counts say how many have no stored
text. The calls go through run_paid_step, with a quote and an approved cap.
"""

import json
from datetime import date
from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.activity_extraction.extraction import MAX_PROMPT_CHARS, OrgInput
from vdl_tools.shared_tools.activity_extraction.extraction import build_inputs as extraction_requests
from vdl_tools.shared_tools.activity_extraction.general import GENERAL_EXTRACTION_PROMPT_V2_DEEPSEEK
from vdl_tools.shared_tools.activity_extraction.pipeline import ExtractionResult, build_result
from vdl_tools.shared_tools.activity_extraction.website_text import stored_website_texts
from vdl_tools.shared_tools.parquet_cache import get_lineage
from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import FALLBACK
from vdl_tools.shared_tools.taxonomy_mapping.engine.paid_steps import (
    PRICES,
    RequestGroup,
    open_session,
    run_paid_step,
    stop_if_unfinished,
    token_cost,
)

# The prompt and model of every extraction the engine maps. inputs.py reads the fields it asks for.
PROMPT = GENERAL_EXTRACTION_PROMPT_V2_DEEPSEEK

# The run's own copy of the extraction, in the run's folder
EXTRACTION_FOLDER = "extraction"

# Baseten allows 120 requests a minute on our account; 16 at once were refused in December 2026
EXTRACTION_WORKERS = 8

# Added to an organization's id for its second text. The cache keeps one answer per id, so with the same id the
# description's answer would replace the website's, and a re-run would pay for the website again.
FALLBACK_SUFFIX = "#description"

# For the quote: tokens per call, measured on 1,500 answers of December 2026. The prompt is in the fixed part
INPUT_TOKENS_FIXED = 3950
INPUT_TOKENS_PER_CHAR = 0.213
OUTPUT_TOKENS = 5210


def stop_if_other_prompt(extraction_uri: str) -> None:
    """Stop when an extraction was made with another prompt or model than new organizations would get."""
    earlier = get_lineage(f"{extraction_uri}/activity_extraction_orgs.parquet")
    current = build_result([], [], {}, {}, run_id="", prompt=PROMPT).lineage
    for name in ("model", "prompt_sha256", "schema_sha256"):
        if earlier.get(name) != current[name]:
            raise ValueError(f"{extraction_uri} was made with another {name} ({earlier.get(name)}, now "
                             f"{current[name]}). New organizations would be read differently from the others.")


# ---------------------------------------------------------------------------
# The text each organization is sent
# ---------------------------------------------------------------------------

def description_text(organization: pd.Series) -> str | None:
    """An organization's description, in the form the model gets it; None if it has none."""
    description = str(organization["Description"] or "").strip() if pd.notna(organization["Description"]) else ""
    website = organization["Website"]
    has_website = isinstance(website, str) and website.strip()
    return f"URL: {website if has_website else 'unknown'}\nTEXT: {description}" if description else None


def first_texts(new_orgs: pd.DataFrame, website_exclusions: Path | None) -> pd.DataFrame:
    """
    The first text of each organization: its website's, or its description where no website text is stored.

    Parameters:
        new_orgs: One row per organization, with uid, Organization, Website and Description.
        website_exclusions: A csv of recorded websites that aren't the organization's (uid, website_usable).

    Returns:
        new_orgs without Description, plus source ("website", "description" or "none") and text.
    """
    usable_site = new_orgs["Website"]
    if website_exclusions is not None:
        sites = pd.read_csv(website_exclusions, dtype=str)
        excluded = sites.loc[sites["website_usable"].str.strip().str.lower() == "false", "uid"].str.strip()
        usable_site = usable_site.mask(new_orgs["uid"].isin(excluded))
    website_texts = stored_website_texts(usable_site.tolist(), PROMPT.text)

    from_website = usable_site.map(website_texts)
    from_description = new_orgs.apply(description_text, axis=1)
    texts = new_orgs.drop(columns="Description")
    texts["text"] = from_website.fillna(from_description)
    texts["source"] = "none"
    texts.loc[from_description.notna(), "source"] = "description"
    texts.loc[from_website.notna(), "source"] = "website"

    n_no_text = int((usable_site.fillna("").str.strip().ne("") & from_website.isna()).sum())
    print(f"Extraction: {len(texts):,} new organizations, by the text they send: "
          f"{texts['source'].value_counts().to_dict()}")
    if n_no_text:
        print(f"  {n_no_text:,} of them have a website with no stored text. Scrape those first if they should be read "
              "from their website.")
    return texts


def fallback_texts(new_orgs: pd.DataFrame, texts: pd.DataFrame, profiles: dict) -> pd.DataFrame:
    """
    The description of each organization whose website gave no lines of work, or shows another organization.

    Parameters:
        new_orgs, texts: As in first_texts.
        profiles: uid -> the model's answer to the first text. An organization without one is left out: a
            failed call doesn't mean "no lines of work".
    """
    from_website = texts.loc[texts["source"] == "website", "uid"]
    falls_back = [uid for uid in from_website if uid in profiles
                  and (not profiles[uid].activities or profiles[uid].site_matches_organization == "no")]
    orgs = new_orgs[new_orgs["uid"].isin(falls_back)]
    fallback = orgs.drop(columns="Description").assign(
        text=[description_text(org) for _, org in orgs.iterrows()], source=FALLBACK)
    return fallback.dropna(subset=["text"])


# ---------------------------------------------------------------------------
# The calls
# ---------------------------------------------------------------------------

def extraction_cache(session):
    """The prompt cache of the extraction's answers."""
    # imported here because it needs config.ini, which the test runner doesn't have
    from vdl_tools.shared_tools.openai.prompt_response_cache_instructor import InstructorPRC
    return InstructorPRC(session=session, prompt_str=PROMPT.text, prompt_name=PROMPT.prompt_name,
                         response_model=PROMPT.response_model, model=PROMPT.model, filter_by_model=True,
                         api_backend=PROMPT.api_backend)


def ask(session, texts: pd.DataFrame, folder: Path, cap_usd: float | None, run: bool) -> dict | None:
    """Send these texts, as one paid step; a "request_id" column holds each one's id in the cache."""
    organizations = [OrgInput(uid=row.request_id, name=row.Organization) for row in texts.itertuples()]
    requests, _ = extraction_requests(organizations, PROMPT, dict(zip(texts["request_id"], texts["text"])))
    price = PRICES[PROMPT.model]
    dollars = {request_id: token_cost(price, INPUT_TOKENS_FIXED + INPUT_TOKENS_PER_CHAR * len(text), OUTPUT_TOKENS)
               for request_id, text in requests}
    group = RequestGroup(cache=extraction_cache(session), requests=requests, quoted_usd=dollars,
                         call_kwargs={"max_output_tokens": PROMPT.max_output_tokens})
    return run_paid_step("extraction", [group], price, cap_usd, folder, run=run, max_workers=EXTRACTION_WORKERS)


def read_profiles(step: dict) -> dict:
    """The model's answers, as request id -> profile."""
    return {request_id: PROMPT.response_model.model_validate_json(response["response_text"])
            for request_id, response in step["answers"][0].items()}


# ---------------------------------------------------------------------------
# The step
# ---------------------------------------------------------------------------

def extraction_tables(texts: pd.DataFrame, profiles: dict, run_id: str) -> ExtractionResult:
    """One pass's rows of the extraction's tables, for texts with one row per organization."""
    organizations = [OrgInput(uid=row.uid, name=row.Organization, url=row.Website if pd.notna(row.Website) else None)
                     for row in texts.itertuples()]
    inputs, meta = extraction_requests(organizations, PROMPT, dict(zip(texts["uid"], texts["text"])))
    result = build_result(organizations, inputs, meta, profiles, run_id=run_id, prompt=PROMPT)
    source = texts.set_index("uid")["source"]
    is_fallback = source.eq(FALLBACK).all()
    result.organizations["text_source"] = FALLBACK if is_fallback else "website or description"
    result.activities["text_source"] = result.activities["uid"].map(source)
    return result


def extract_new_organizations(new_orgs: pd.DataFrame, extraction_uri: str | None,
                              earlier: tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame] | None, folder: Path,
                              cap_usd: float | None = None, run: bool = False,
                              website_exclusions: Path | None = None) -> dict | None:
    """
    Read the new organizations' lines of work, and save them with the earlier ones in the run's folder.

    Parameters:
        new_orgs: The organizations to read, with uid, Organization, Website and Description.
        extraction_uri: The extraction to add them to; None for a project's first extraction.
        earlier: Its tables, from inputs.read_extraction; None for a first extraction.
        folder: This run's own folder. The result goes to its "extraction" folder, laid out like a published one.
        cap_usd: The most this step may cost, both passes together, as approved.
        run: False makes no calls.
        website_exclusions: See first_texts.

    Returns:
        What was read and paid, also saved as extraction/run.json; None when there are calls to pay for and run
        is False.
    """
    if extraction_uri is not None:
        stop_if_other_prompt(extraction_uri)
    texts = first_texts(new_orgs, website_exclusions)
    sent = texts[texts["source"] != "none"].assign(request_id=lambda t: t["uid"])
    with open_session() as session:
        step = ask(session, sent, folder, cap_usd, run)
        if step is None:
            print("  Websites that give no lines of work are sent again as descriptions, once these are answered.")
            return None
        stop_if_unfinished("extraction", step["failed"])
        first_profiles = read_profiles(step)
        n_from_cache, n_new = step["n_from_cache"], step["n_new"]

        # the second pass is quoted and paid as the same step, so one cap covers both
        fallback = fallback_texts(new_orgs, texts, first_profiles)
        fallback["request_id"] = fallback["uid"] + FALLBACK_SUFFIX
        if len(fallback):
            print(f"  {len(fallback):,} websites gave nothing usable: sending the description")
            step = ask(session, pd.concat([sent, fallback], ignore_index=True), folder, cap_usd, run)
            if step is None:
                return None
            stop_if_unfinished("extraction", step["failed"])
            n_from_cache += step["n_from_cache"] - len(first_profiles)
            n_new += step["n_new"]
    fallback_profiles = {request_id.removesuffix(FALLBACK_SUFFIX): profile
                         for request_id, profile in read_profiles(step).items() if request_id.endswith(FALLBACK_SUFFIX)}

    # the new rows, after the earlier ones; a first extraction has no earlier rows
    earlier_tables = [[], [], []] if earlier is None else [[table] for table in earlier]
    parts = [extraction_tables(sent, first_profiles, folder.name)]
    if len(fallback):
        parts.append(extraction_tables(fallback, fallback_profiles, f"{folder.name}_fallback"))
    organizations = pd.concat(earlier_tables[0] + [part.organizations for part in parts], ignore_index=True)
    activity_tables = earlier_tables[1] + [part.activities for part in parts if len(part.activities)]
    activities = pd.concat(activity_tables or [parts[0].activities], ignore_index=True)
    # an organization with nothing to send gets a row here, so this run doesn't try it again
    new_sent = pd.concat([texts, fallback.drop(columns="request_id")], ignore_index=True)
    new_sent["text"] = new_sent["text"].str[:MAX_PROMPT_CHARS]
    texts_sent = pd.concat(earlier_tables[2] + [new_sent], ignore_index=True)

    paid = step["record"]
    summary = {
        "run_date": date.today().isoformat(), "added_to": None if extraction_uri is None else str(extraction_uri), "model": PROMPT.model,
        "prompt_name": PROMPT.prompt_name, "organizations_added": len(new_orgs),
        "text_sent": texts["source"].value_counts().to_dict(), "description_fallback": len(fallback),
        "lines_of_work_added": sum(len(part.activities) for part in parts),
        "quote_usd": sum(one_try["quote_usd"] for one_try in paid["tries"]), "cap_usd": paid["cap_usd"],
        "spent_usd": paid["spent_usd"],
        "answers_from": {"cache": n_from_cache, "new calls": n_new, "not answered": len(step["failed"])},
    }
    # run.json last: an extraction without it is not finished
    out = folder / EXTRACTION_FOLDER
    ExtractionResult(organizations, activities, parts[0].lineage).save(out)
    texts_sent.to_parquet(out / "texts_sent.parquet", index=False)
    (out / "run.json").write_text(json.dumps(summary, indent=2))
    return summary
