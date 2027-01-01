"""
The organizations to map and their texts
========================================

A text is one line of work from the activity extraction, or an organization's description.

- ``read_extraction`` reads a published extraction run.
- ``build_inputs``    turns a table of organizations and that run into (orgs, units).

The organizations come in as a table, so a run can keep its own list when the shared pool changes. No paid
calls.
"""

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.parquet_cache import read_dataframe

# A text's id is "<uid>#d<index>" for a line of work from the first extraction pass, "<uid>#f<index>" for
# one from the description fallback, and "<uid>#description" for a description. The ids are part of the
# prompt cache's key, so changing them means paying for the scores again.
UNIT_ID = "activity_id"
FIRST_PASS_TAG = "d"
FALLBACK_TAG = "f"
DESCRIPTION_SUFFIX = "description"

# The extraction's second pass, on the description of organizations whose website gave nothing
FALLBACK = "description fallback"

# The fields of a line of work that Jev reads, in order, with their labels. The names are those of the v2
# extraction prompt. Any change here changes every text, so everything is paid for and scored again.
# `specificity` is left out: it is only for reports.
STATE_FIELDS_V2 = {
    "activity": "Activity",
    "what_happens": "What happens",
    "subject": "Subject",
    "aim": "Aim",
    "methods": "Methods",
    "who_carries_it_out": "Who carries it out",
    "who_it_serves": "Who it serves",
    "geography": "Geography",
}

POOL_COLUMNS = ["uid", "Organization", "Org Type", "Description", "Funding", "Website"]


def read_extraction(extraction_uri: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    Read a published activity extraction run.

    Returns:
        ext_orgs: one row per (organization, text sent).
        activities: one row per line of work.
        texts_sent: which text each organization was sent, and the website it came from.
    """
    ext_orgs = read_dataframe(f"{extraction_uri}/activity_extraction_orgs.parquet")
    activities = read_dataframe(f"{extraction_uri}/activity_extraction_activities.parquet")
    texts_sent = pd.read_parquet(f"{extraction_uri}/texts_sent.parquet", columns=["uid", "source", "Website"])
    return ext_orgs, activities, texts_sent


def unit_state(row: pd.Series) -> str:
    """The text Jev reads for one line of work: its labelled fields, one per line."""
    return "\n".join(f"{label}: {str(row[column]).strip()}" for column, label in STATE_FIELDS_V2.items())


def build_inputs(pool: pd.DataFrame, ext_orgs: pd.DataFrame, activities: pd.DataFrame,
                 texts_sent: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    The organizations and their texts.

    - A website that the extraction says shows another organization gives no lines of work. That
      organization keeps the lines its description fallback gave.
    - Each description is one more text, unless the organization's lines of work came from it.

    Parameters:
        pool: One row per organization, with the columns in POOL_COLUMNS.
        ext_orgs, activities, texts_sent: From read_extraction.

    Returns:
        orgs: the pool plus n_lines, has_description, text_status (where its lines of work come from, or
            why it has none), first_text (what the first pass was sent), site_match and
            site_match_evidence. Website is the one the extraction was given, else the pool's.
        units: one row per text, with activity_id, uid, unit_kind ("line of work" or "description"),
            text_source, state (the text Jev reads) and the extraction's own fields.
    """
    if missing := set(POOL_COLUMNS) - set(pool.columns):
        raise ValueError(f"The table of organizations has no {sorted(missing)}")
    orgs = pool[POOL_COLUMNS].copy()
    orgs["uid"] = orgs["uid"].astype(str)
    if orgs["uid"].duplicated().any():
        raise ValueError("An organization appears twice in the table of organizations")
    ext_orgs = ext_orgs.assign(uid=ext_orgs["uid"].astype(str))
    texts_sent = texts_sent.assign(uid=texts_sent["uid"].astype(str))
    acts = activities.assign(uid=activities["uid"].astype(str))
    acts = acts[acts["uid"].isin(orgs["uid"])]

    # leave out lines of work from websites that show another organization
    first_pass = ext_orgs[ext_orgs["text_source"] != FALLBACK]
    mismatch = set(first_pass.loc[first_pass["site_matches_organization"].eq("no"), "uid"])
    dropped = acts["uid"].isin(mismatch) & acts["text_source"].eq("website")
    print(f"Dropped {int(dropped.sum())} lines of work from {acts.loc[dropped, 'uid'].nunique()} websites "
          "the extraction judged to be another organization's")
    acts = acts[~dropped]

    # ids, and the text Jev reads
    acts = acts.sort_values(["uid", "text_source", "activity_index"]).reset_index(drop=True)
    acts = acts.drop(columns=["activity_id"]).rename(columns={"name": "Organization"})
    tag = np.where(acts["text_source"].eq(FALLBACK), FALLBACK_TAG, FIRST_PASS_TAG)
    acts.insert(0, UNIT_ID, acts["uid"] + "#" + tag + acts["activity_index"].astype(str))
    acts["state"] = [unit_state(row) for _, row in acts.iterrows()]
    acts["unit_kind"] = "line of work"
    if acts[UNIT_ID].duplicated().any():
        raise ValueError("Line-of-work ids repeat")

    # where each organization's lines of work come from; later lines overwrite earlier ones
    source = orgs["uid"].map(acts.groupby("uid")["text_source"].first())
    orgs["n_lines"] = orgs["uid"].map(acts.groupby("uid").size()).fillna(0).astype(int)
    orgs["text_status"] = "no text sent"
    orgs.loc[orgs["uid"].isin(ext_orgs["uid"]), "text_status"] = "no lines of work"
    orgs.loc[orgs["uid"].isin(mismatch), "text_status"] = "site is another organization's"
    orgs.loc[source.eq("website"), "text_status"] = "lines of work from website"
    orgs.loc[source.isin(["description", FALLBACK]), "text_status"] = "lines of work from description"

    # for Report 1: what the first pass was sent, the website it was given, and the site check
    first_sent = texts_sent[texts_sent["source"] != FALLBACK].drop_duplicates("uid").set_index("uid")
    orgs["first_text"] = orgs["uid"].map(first_sent["source"]).fillna("none")
    site_given = orgs["uid"].map(first_sent["Website"]).replace("", np.nan)
    orgs["Website"] = site_given.fillna(orgs["Website"].replace("", np.nan))
    site_check = first_pass.drop_duplicates("uid").set_index("uid")
    orgs["site_match"] = orgs["uid"].map(site_check["site_matches_organization"]).fillna("")
    orgs["site_match_evidence"] = orgs["uid"].map(site_check["site_match_evidence"]).fillna("")

    # descriptions as texts, unless the lines of work already came from the description
    text = orgs["Description"].fillna("").astype(str).str.strip()
    orgs["has_description"] = text != ""
    use = orgs["has_description"] & (orgs["text_status"] != "lines of work from description")
    descriptions = pd.DataFrame({
        UNIT_ID: orgs.loc[use, "uid"] + "#" + DESCRIPTION_SUFFIX,
        "uid": orgs.loc[use, "uid"], "Organization": orgs.loc[use, "Organization"],
        "text_source": "stored description", "state": text[use], "unit_kind": "description",
    })
    return orgs, pd.concat([acts, descriptions], ignore_index=True)
