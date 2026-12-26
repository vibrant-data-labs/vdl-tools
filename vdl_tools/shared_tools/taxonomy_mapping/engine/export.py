"""
Turn scores and checker answers into one mapping per organization
=================================================================

``build_export`` makes every table and ``write_export`` writes them. No paid calls. The steps:

1. Match each text under the adopted rule (match_rules.py) and keep its deepest matches, its "paths".
2. Move a text that stopped above the checked level down to an entry its organization reached, where the
   text's own score allows.
3. Add the deepest level under each matched parent.
4. Roll the texts up to organizations and split each organization's funding across its paths.
5. Shape the export files, and the files the dashboard reads.

Moved from oneearth/jev/solutions/export_full.py. The tables, by their names in ``settings.export_files``:

- ``funding``: one row per (organization, path), with the share of the organization's funding.
- ``paths``: the same paths, with the best Jev score and the number of texts behind each.
- ``text_paths``: each text's own paths and how each was matched.
- ``orgs``: every organization of the run, with its ``mapping_status``.
- ``dashboard_funding``, ``dashboard_evidence``, ``dashboard_orgs``, ``dashboard_flags``,
  ``dashboard_taxonomy``: what the climate-landscape loader and the dashboard app read.
"""

import json
from pathlib import Path

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import UNIT_ID
from vdl_tools.shared_tools.taxonomy_mapping.engine.match_rules import checker_yes, score_matrix, three_zone_rule
from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

# The loader turns these placeholders back into empty values. It groups rows by their level names, and pandas
# drops rows with an empty name from a groupby.
PLACEHOLDER = "No_Level_"

DASHBOARD_LEVELS = ["level0", "level1", "level2", "level3"]


# ---------------------------------------------------------------------------
# Paths per text
# ---------------------------------------------------------------------------

def deepest_paths(d: dict, matched: np.ndarray, settings: MappingSettings) -> pd.DataFrame:
    """
    Each text's paths: its matched entries with no matched entry under them.

    Returns:
        One row per (text, path) with activity_id, prob (the text's score on the path's last entry), the
        level columns (None below the path's end) and matched_by.
    """
    has_child = np.zeros_like(matched)
    for level in settings.levels[1:]:
        for column in d["columns"][level]:
            has_child[:, d["parent"][column]] |= matched[:, column]
    rows, columns = np.where(matched & ~has_child)

    paths = pd.DataFrame({UNIT_ID: d["units"][UNIT_ID].to_numpy()[rows],
                          "node_id": d["nodes"]["node_id"].to_numpy()[columns],
                          "prob": d["S"][rows, columns]})
    paths = paths.merge(d["nodes"][["node_id", "level", *settings.levels]], on="node_id")

    is_checked = paths["level"] == settings.checked_level
    accepted = paths["prob"] >= settings.check_band[1]
    paths["matched_by"] = "plain cutoff rule"
    paths.loc[is_checked & accepted, "matched_by"] = f"{settings.checked_level} accepted on Jev's score"
    paths.loc[is_checked & ~accepted, "matched_by"] = f"{settings.checked_level} in the band, the checker said yes"
    return paths.drop(columns=["node_id", "level"])


def move_stopped_lines(paths: pd.DataFrame, units: pd.DataFrame, scores: pd.DataFrame,
                       settings: MappingSettings) -> pd.DataFrame:
    """
    Move a stopped text down to its organization's deeper match, where the text's own score allows.

    A text "stops" at an entry when it matched nothing under it. If another text of the same organization
    reached entries under it, the stopped text moves to each of those it scored ``stopped_line_cutoff`` or
    higher on itself. A text moved to the middle level is then tested the same way one level down. A text
    with no such entry keeps its path.

    Parameters:
        paths: From deepest_paths.
        units: The texts, with activity_id and uid.
        scores: One row per (text, entry), with level, prob and the entry's path.
        settings: The taxonomy's settings.

    Returns:
        ``paths`` with the moved rows replaced, plus folded_from: the level a moved text stopped at.
    """
    paths = paths.assign(folded_from=None)
    cutoff = settings.stopped_line_cutoff
    if cutoff is None:
        return paths
    top, middle, checked = settings.levels
    paths["uid"] = paths[UNIT_ID].map(units.set_index(UNIT_ID)["uid"])

    # what each organization's texts reached, before any move
    org_middle = paths.loc[paths[middle].notna(), ["uid", top, middle]].drop_duplicates()
    org_checked = paths.loc[paths[checked].notna(), ["uid", top, middle, checked]].drop_duplicates()

    # each text's own scores from the cutoff up
    high = scores[scores["prob"] >= cutoff]
    middle_scores = high.loc[high["level"] == middle, [UNIT_ID, top, middle, "prob"]]
    checked_scores = high.loc[high["level"] == checked, [UNIT_ID, top, middle, checked, "prob"]]

    # first move: texts stopped at the top level, to the middle entries they scored
    at_top = paths[paths[middle].isna()]
    to_middle = at_top[[UNIT_ID, "uid", top]].merge(org_middle, on=["uid", top])
    to_middle = to_middle.merge(middle_scores, on=[UNIT_ID, top, middle])
    to_middle = to_middle.assign(**{checked: None}, folded_from=top)

    # second move: texts at the middle level, as matched or after the first move, to the checked entries they scored
    stopped_middle = paths[paths[middle].notna() & paths[checked].isna()].assign(folded_from=middle)
    at_middle = pd.concat([stopped_middle, to_middle], ignore_index=True)
    to_checked = at_middle[[UNIT_ID, "uid", top, middle, "folded_from"]].merge(org_checked, on=["uid", top, middle])
    to_checked = to_checked.merge(checked_scores, on=[UNIT_ID, top, middle, checked])

    # a text moved to the middle level keeps that path only where it went no further
    went_further = to_checked[[UNIT_ID, top, middle]].drop_duplicates()
    to_middle = to_middle.merge(went_further, on=[UNIT_ID, top, middle], how="left", indicator=True)
    to_middle = to_middle[to_middle["_merge"] == "left_only"].drop(columns="_merge")

    # drop the stopped paths that moved, then add their new paths
    from_top = to_checked.loc[to_checked["folded_from"] == top, [UNIT_ID, top]]
    moved_top = pd.concat([to_middle[[UNIT_ID, top]], from_top]).drop_duplicates()
    moved_middle = to_checked.loc[to_checked["folded_from"] == middle, [UNIT_ID, top, middle]].drop_duplicates()
    keep = paths.merge(moved_top.assign(left_top=True), on=[UNIT_ID, top], how="left")
    keep = keep.merge(moved_middle.assign(left_middle=True), on=[UNIT_ID, top, middle], how="left")
    moved = ((keep[middle].isna() & keep["left_top"].eq(True))
             | (keep[middle].notna() & keep[checked].isna() & keep["left_middle"].eq(True)))
    new_rows = pd.concat([to_middle, to_checked], ignore_index=True).assign(matched_by="moved down")
    out = pd.concat([keep.loc[~moved, paths.columns], new_rows[paths.columns]], ignore_index=True)
    out = out.drop_duplicates([UNIT_ID, *settings.levels])
    print(f"Stopped lines moved down (own score {cutoff} or higher on the organization's deeper entry): "
          f"{moved_top[UNIT_ID].nunique():,} texts from a {top}, {moved_middle[UNIT_ID].nunique():,} from a {middle}")
    return out.drop(columns="uid").reset_index(drop=True)


def add_deepest(paths: pd.DataFrame, deepest_scores: pd.DataFrame | None, settings: MappingSettings) -> pd.DataFrame:
    """Give each path one row per deepest entry scored ``deepest_cutoff`` or higher under it; others keep one row."""
    deepest, deepest_prob = settings.deepest_level, f"{settings.deepest_level} prob"
    if deepest_scores is None:
        return paths.assign(**{deepest: None, deepest_prob: np.nan})
    hits = deepest_scores[deepest_scores["prob"] >= settings.deepest_cutoff].rename(columns={"prob": deepest_prob})
    hits = hits[[UNIT_ID, *settings.levels, deepest, deepest_prob]]
    return paths.merge(hits, on=[UNIT_ID, *settings.levels], how="left")


def not_recommended_flag(rows: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                         settings: MappingSettings) -> pd.Series:
    """The ``not_recommended`` flag of each row's last entry."""
    levels, deepest = settings.levels, settings.deepest_level
    # entries are found by their path, with "" below its end
    flags = nodes[[*levels, "not_recommended"]].fillna("")
    flag = rows[levels].fillna("").merge(flags, on=levels, how="left")["not_recommended"].astype(bool).to_numpy()
    # rows that reach the deepest level take that entry's own flag
    if rows[deepest].notna().any():
        deepest_flags = deepest_entries[[*levels, deepest, "not_recommended"]]
        own = rows[[*levels, deepest]].merge(deepest_flags, on=[*levels, deepest], how="left")["not_recommended"]
        flag = np.where(rows[deepest].notna().to_numpy(), own.eq(True).to_numpy(), flag)
    return pd.Series(flag, index=rows.index)


# ---------------------------------------------------------------------------
# Organizations and their funding
# ---------------------------------------------------------------------------

def org_paths_with_funding(paths: pd.DataFrame, units: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """
    Roll text paths up to organizations and split each organization's funding.

    Each matched text gets a share of its organization's funding (``text_counts``; equal by default). The
    share is split equally across the text's top entries, then its middle entries in each, then its checked
    entries in each of those. A text that stops higher keeps its share there. The deepest entries under a
    checked entry share its part equally.

    Returns:
        One row per (organization, path) with uid, the level columns, FundingFrac (adds to 1 per
        organization), prob (the best score any text gave the path) and n_texts.
    """
    levels, deepest = settings.levels, settings.deepest_level
    top, middle, checked = levels
    # each text's paths down to the checked level; "" for an empty level, so groupby keeps the row
    text = paths.merge(units[[UNIT_ID, "uid", "count"]], on=UNIT_ID)
    text[levels] = text[levels].fillna("")
    text = text.groupby([UNIT_ID, "uid", "count", *levels], as_index=False)["prob"].max()

    # each text's share of its organization, then top down
    org_total = text.drop_duplicates(UNIT_ID).groupby("uid")["count"].sum()
    text["share"] = text["count"] / text["uid"].map(org_total)
    text["share"] /= text.groupby(UNIT_ID)[top].transform("nunique")
    text["share"] /= text.groupby([UNIT_ID, top])[middle].transform("nunique")
    text["share"] /= text.groupby([UNIT_ID, top, middle])[checked].transform("nunique")
    org = text.groupby(["uid", *levels], as_index=False).agg(
        FundingFrac=("share", "sum"), prob=("prob", "max"), n_texts=(UNIT_ID, "nunique"))

    # one row per deepest entry any of the organization's texts matched there
    deepest_rows = paths[paths[deepest].notna()].merge(units[[UNIT_ID, "uid"]], on=UNIT_ID)
    deepest_rows = deepest_rows[["uid", *levels, deepest]].drop_duplicates()
    deepest_rows[levels] = deepest_rows[levels].fillna("")
    org = org.merge(deepest_rows, on=["uid", *levels], how="left")
    org["FundingFrac"] /= org.groupby(["uid", *levels])["uid"].transform("size")
    org[levels] = org[levels].replace("", None)
    check_fractions(org.groupby("uid")["FundingFrac"].sum())
    return org


def check_fractions(totals: pd.Series) -> None:
    """Stop unless every organization's funding fractions add to 1."""
    if not ((totals - 1).abs() < 1e-9).all():
        raise ValueError("Funding fractions do not add to 1 for some organizations")


def mapping_status(orgs: pd.DataFrame, units: pd.DataFrame, matched_uids: pd.Series) -> pd.Series:
    """Each organization's status: matched, unmatched (it had texts, none matched), or why it had no text."""
    status = orgs["text_status"].where(~orgs["uid"].isin(units["uid"]), "unmatched")
    return status.where(~orgs["uid"].isin(matched_uids), "matched")


# ---------------------------------------------------------------------------
# The export files
# ---------------------------------------------------------------------------

def funding_and_path_tables(org: pd.DataFrame, names: pd.Series,
                            settings: MappingSettings) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The ``funding`` and ``paths`` tables, in the column layout both projects' exports use."""
    top, middle, checked = settings.levels
    deepest = settings.deepest_level
    has_middle, has_checked = org[middle].notna(), org[checked].notna()
    middle_with_top = org[top] + ": " + org[middle]
    level1 = middle_with_top.where(has_middle, f"{PLACEHOLDER}1_" + org[top])
    level2 = org[checked].where(has_checked, f"{PLACEHOLDER}2_" + level1)

    funding = pd.DataFrame({
        "id": org["uid"],
        "cat_level": has_middle.astype(int) + has_checked.astype(int),     # 0, 1 or 2: where the path stops
        "level0": org[top], "level1": level1, "level2": level2,
        "FundingFrac": org["FundingFrac"], "Organization": org["uid"].map(names),
        checked: org[checked], f"{checked} Label": org[checked], deepest: org[deepest],
        "not_recommended": org["not_recommended"]})

    # the name of the deepest level each path reaches
    reached = pd.Series(top, index=org.index).where(~has_middle, middle).where(~has_checked, checked)
    reached = reached.where(org[deepest].isna(), deepest)
    paths = pd.DataFrame({
        "id": org["uid"], "Organization": org["uid"].map(names),
        top: org[top], middle: middle_with_top.where(has_middle, None), checked: org[checked], deepest: org[deepest],
        "prob": org["prob"], "n_texts": org["n_texts"], "deepest_match": reached,
        "not_recommended": org["not_recommended"]})
    return funding, paths


# ---------------------------------------------------------------------------
# The dashboard files
# ---------------------------------------------------------------------------

def dashboard_levels(org: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """
    Each organization path as the loader's ``cat_level`` and ``level0`` to ``level3``.

    A path that stops above the checked level gets "<name> (other)" one level down, so the dashboard can
    filter on it. Levels below that get a placeholder. ``cat_level`` is the last level with a name.
    """
    top, middle, checked = settings.levels
    deepest = settings.deepest_level
    has_middle, has_checked, has_deepest = org[middle].notna(), org[checked].notna(), org[deepest].notna()
    level1 = org[middle].where(has_middle, org[top] + settings.other_suffix)
    level2 = org[checked].where(has_checked, org[middle] + settings.other_suffix)
    level2 = level2.where(has_middle, f"{PLACEHOLDER}2_" + level1)
    level3 = org[deepest].where(has_deepest, f"{PLACEHOLDER}3_" + level2.where(has_middle, level1))
    cat_level = np.where(has_deepest, 3, np.where(has_middle, 2, 1))
    return pd.DataFrame({"cat_level": cat_level, "level0": org[top], "level1": level1, "level2": level2,
                         "level3": level3}, index=org.index)


def without_placeholders(levels: pd.DataFrame) -> pd.DataFrame:
    """``level0`` to ``level3`` with the placeholders emptied."""
    shown = levels[DASHBOARD_LEVELS]
    return shown.mask(shown.apply(lambda column: column.str.startswith(PLACEHOLDER)))


def text_evidence(units: pd.DataFrame) -> pd.Series:
    """What the dashboard shows of each text, by text id: a line of work with its quote, or the description."""
    from_description = units["text_source"].astype(str).str.contains("description")
    quote_from = np.where(from_description, "Quote from the organization's description: ", "Quote from the website: ")
    line = ("Line of work (" + units["prominence"].fillna("prominence not given") + "): "
            + units["activity"].fillna("") + "\n\n" + units["what_happens"].fillna("") + "\n\n"
            + quote_from + units["evidence"].fillna(""))
    description = "Organization description: " + units["state"].fillna("")
    evidence = line.where(units["unit_kind"] != "description", description)
    return pd.Series(evidence.to_numpy(), index=units[UNIT_ID].to_numpy())


def match_reasons(texts: pd.DataFrame, checks: pd.DataFrame, nodes: pd.DataFrame,
                  settings: MappingSettings) -> list[str]:
    """
    Why each text matched its path, in a sentence or two; one per row of ``texts``.

    ``texts`` is the ``text_paths`` table. Its ``prob`` is the text's score on the last entry of the path
    down to the checked level.
    """
    top, middle, checked = settings.levels
    deepest = settings.deepest_level
    low, high = settings.check_band
    node_id_of = nodes[nodes["level"] == checked].set_index(settings.levels)["node_id"]
    checker_reason = checks[checks["answer"] == "yes"].set_index([UNIT_ID, "node_id"])["reason"]

    reasons = []
    for row in texts.to_dict("records"):
        prob = row["prob"]
        has_middle, has_checked = isinstance(row[middle], str), isinstance(row[checked], str)
        if isinstance(row["folded_from"], str):
            reached = row[checked] if has_checked else row[middle]
            reason = (f"On its own this line matched the {row['folded_from']} but nothing under it. Other lines of "
                      f"this organization reached \"{reached}\", and Jev scored this line {prob:.2f} on it "
                      f"({settings.stopped_line_cutoff} or higher), so it counts there.")
        elif has_checked and prob >= high:
            reason = f"Jev scored this {checked} {prob:.2f}; {high} or higher is accepted without a check."
        elif has_checked:
            node_id = node_id_of[(row[top], row[middle], row[checked])]
            reason = (f"Jev scored this {checked} {prob:.2f}, between {low} and {high}, so an AI checker read "
                      f"the line and the {checked}'s definition and said yes: "
                      f"{checker_reason[(row[UNIT_ID], node_id)]}")
        else:
            level = middle if has_middle else top
            lowest = settings.lowest_cutoff
            scored = f"Jev scored this {level} " + (f"{prob:.2f}" if prob >= lowest else f"below {lowest}")
            if prob >= settings.fallback_cutoff:
                reason = (f"{scored}, high enough to match. {top}s and {middle}s are matched on Jev's scores alone, "
                          f"and no {checked} under it was accepted for this line.")
            else:
                # the plain cutoff rule matched an entry under it, which brought it in but was not kept
                reason = (f"{scored}, but a {checked} under it scored high enough on the plain cutoff rule to bring "
                          f"it in. That {checked} was not kept (below {high}, and the checker did not say yes), so "
                          "the match stops here.")
        if isinstance(row[deepest], str):
            reason += (f" Jev scored the {deepest} \"{row[deepest]}\" {row[f'{deepest} prob']:.2f} "
                       f"({settings.deepest_cutoff} or higher counts).")
        reasons.append(reason)
    return reasons


def dashboard_evidence(org: pd.DataFrame, levels: pd.DataFrame, text_paths: pd.DataFrame, units: pd.DataFrame,
                       checks: pd.DataFrame, nodes: pd.DataFrame, run_name: str,
                       settings: MappingSettings) -> pd.DataFrame:
    """
    The texts behind each organization path, for the dashboard's "Why this match?".

    A text supports an organization path when it has the same organization and top entry, and at each level
    below, the text's own path either stops or names the same entry. The most specific texts come first,
    then the highest scores.

    Returns:
        One row per organization path, named as the dashboard shows it, with ``explanations``: a JSON list
        of {path, evidence, reason, source}, one item per text.
    """
    top, middle, checked = settings.levels
    below_top = [middle, checked, settings.deepest_level]
    texts = text_paths.merge(units[[UNIT_ID, "uid"]], on=UNIT_ID)
    texts["evidence"] = texts[UNIT_ID].map(text_evidence(units))
    texts["reason"] = match_reasons(texts, checks, nodes, settings)
    texts["depth"] = texts[below_top].notna().sum(axis=1)

    # every text with every path of its organization under the same top entry, then only those that support it
    shown = without_placeholders(levels)
    org_paths = pd.concat([org[["uid", top, *below_top]], shown], axis=1)
    pairs = org_paths.merge(texts, on=["uid", top], suffixes=("", "_text"))
    supports = pd.Series(True, index=pairs.index)
    for level in below_top:
        supports &= pairs[f"{level}_text"].isna() | (pairs[f"{level}_text"] == pairs[level])
    pairs = pairs[supports].sort_values(["depth", "prob"], ascending=False)

    # one item per pair; its path is the text's own, which can be shorter than the organization's
    text_names = pairs[[top, *[f"{level}_text" for level in below_top]]].to_numpy()
    pairs["item"] = [
        {"path": [name for name in names if isinstance(name, str)], "evidence": evidence, "reason": reason,
         "source": f"{run_name} export; text={unit_id}"}
        for names, evidence, reason, unit_id in zip(text_names, pairs["evidence"], pairs["reason"], pairs[UNIT_ID])]

    # one JSON list per path; "" for an empty level, so groupby keeps the row
    pairs[DASHBOARD_LEVELS] = pairs[DASHBOARD_LEVELS].fillna("")
    items = pairs.groupby(["uid", *DASHBOARD_LEVELS], sort=False)["item"]
    out = items.agg(lambda group: json.dumps(list(group), ensure_ascii=False)).rename("explanations").reset_index()
    out[DASHBOARD_LEVELS] = out[DASHBOARD_LEVELS].replace("", None)
    return out.rename(columns={"uid": "id", **dict(zip(DASHBOARD_LEVELS, [top, *below_top]))})


def dashboard_taxonomy(nodes: pd.DataFrame, funding: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """
    The tree the dashboard app draws: every entry down to the checked level, plus each "(other)" entry in use.

    Parameters:
        nodes: From taxonomy.load_nodes.
        funding: The dashboard_funding table.
        settings: The taxonomy's settings.
    """
    levels, suffix = settings.levels, settings.other_suffix
    tree = nodes.rename(columns={"Definition": "definition"})
    tree["level"] = tree["level"].map({level: i for i, level in enumerate(levels)})
    tree["parent"] = [None if row["level"] == 0 else row[levels[row["level"] - 1]] for _, row in tree.iterrows()]
    tree = tree[["level", "name", "parent", "definition", "not_recommended"]]

    others = []
    for i in (1, 2):
        names = funding[f"level{i}"]
        for name in sorted(names[names.str.endswith(suffix)].unique()):
            parent = name.removesuffix(suffix)
            others.append({"level": i, "name": name, "parent": parent, "not_recommended": False,
                           "definition": f"Matched to {parent} but to none of its {levels[i]}s. Kept for review."})
    tree = pd.concat([tree, pd.DataFrame(others)], ignore_index=True)

    # the app finds a parent by its name alone
    if tree["name"].duplicated().any():
        repeated = sorted(tree.loc[tree["name"].duplicated(), "name"])
        raise ValueError(f"Names repeat in the dashboard's taxonomy: {repeated}")
    tree["color"] = tree["name"].map(settings.dashboard_colors)
    tree["not_recommended"] = tree["not_recommended"].astype(bool).map({True: 1, False: ""})
    tree = tree.sort_values("level", kind="stable")
    return tree[["level", "name", "parent", "definition", "color", "not_recommended"]]


def check_dashboard(funding: pd.DataFrame, evidence: pd.DataFrame, nodes: pd.DataFrame,
                    deepest_entries: pd.DataFrame, settings: MappingSettings) -> None:
    """Stop unless fractions add to 1, every name is in the taxonomy, and each path has its explanations once."""
    check_fractions(funding.groupby("id")["FundingFrac"].sum())

    names_of = nodes.groupby("level")["name"].agg(set)
    top_names, middle_names, checked_names = [names_of[level] for level in settings.levels]
    known = {"level0": top_names,
             "level1": middle_names | {name + settings.other_suffix for name in top_names},
             "level2": checked_names | {name + settings.other_suffix for name in middle_names},
             "level3": set(deepest_entries[settings.deepest_level])}
    shown = without_placeholders(funding)
    for level, names in known.items():
        unknown = set(shown[level].dropna()) - names
        if unknown:
            raise ValueError(f"{level} has names not in the taxonomy: {sorted(unknown)[:5]}")

    # the same paths in both files, each once
    keys = ["id", *DASHBOARD_LEVELS]
    in_funding = pd.concat([funding["id"], shown], axis=1).fillna("")
    in_evidence = evidence.drop(columns="explanations").set_axis(keys, axis=1).fillna("")
    if in_funding.duplicated().any() or in_evidence.duplicated().any():
        raise ValueError("A path is in the dashboard's funding or evidence file more than once")
    both = in_funding.merge(in_evidence, on=keys, how="outer", indicator=True)["_merge"].value_counts()
    if both["left_only"] or both["right_only"]:
        raise ValueError(f"{both['left_only']:,} dashboard paths have no explanation, and {both['right_only']:,} "
                         "explained paths are not in the funding file")


def dashboard_tables(org: pd.DataFrame, names: pd.Series, text_paths: pd.DataFrame, units: pd.DataFrame,
                     checks: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                     orgs: pd.DataFrame, run_name: str, settings: MappingSettings) -> dict[str, pd.DataFrame]:
    """The five dashboard tables, checked."""
    deepest = settings.deepest_level
    levels = dashboard_levels(org, settings)
    funding = pd.concat([org[["uid"]].rename(columns={"uid": "id"}), org["uid"].map(names).rename("Organization"),
                         levels, org[["FundingFrac", "not_recommended"]]], axis=1)
    evidence = dashboard_evidence(org, levels, text_paths, units, checks, nodes, run_name, settings)
    check_dashboard(funding, evidence, nodes, deepest_entries, settings)

    # the names the dashboard marks as not recommended
    flagged_deepest = deepest_entries.loc[deepest_entries["not_recommended"], [deepest]]
    flagged_deepest = flagged_deepest.rename(columns={deepest: "name"}).assign(level=deepest)
    flags = pd.concat([nodes.loc[nodes["not_recommended"], ["level", "name"]], flagged_deepest])
    return {"dashboard_funding": funding, "dashboard_evidence": evidence,
            "dashboard_orgs": orgs[["uid", "mapping_status"]],
            "dashboard_flags": flags[["level", "name"]].drop_duplicates(),
            "dashboard_taxonomy": dashboard_taxonomy(nodes, funding, settings)}


# ---------------------------------------------------------------------------
# Counts for run.json
# ---------------------------------------------------------------------------

def export_summary(tables: dict[str, pd.DataFrame], units: pd.DataFrame, checks: pd.DataFrame,
                   has_deepest_scores: bool, checker_name: str, settings: MappingSettings) -> dict:
    """The rule in words, and the counts of what was mapped."""
    top, middle, checked = settings.levels
    deepest = settings.deepest_level
    low, high = settings.check_band
    funding, paths, orgs = tables["funding"], tables["paths"], tables["orgs"]

    # the deepest level each organization reaches, by count and by funding
    order = pd.CategoricalDtype([top, middle, checked, deepest], ordered=True)
    org_reach = paths["deepest_match"].astype(order).groupby(paths["id"]).max().astype(str)
    dollars = orgs.set_index("uid")["Funding"].fillna(0)
    matched_dollars = dollars.reindex(org_reach.index)
    by_status = dollars.groupby(orgs.set_index("uid")["mapping_status"]).sum() / dollars.sum()
    by_reach = matched_dollars.groupby(org_reach).sum() / matched_dollars.sum()

    org_totals = funding.groupby("id")["FundingFrac"].sum()
    unanswered = checks[~checks["answered"]]
    moved = (f"a text stopping at a {top} or {middle} where the organization reached an entry under it moves to each "
             f"such entry it scored {settings.stopped_line_cutoff} or higher on")
    return {
        "rule": (f"{checked}s accepted at Jev {high} or higher, or answered yes by the checker ({checker_name}) from "
                 f"{low} up to {high}; below {low} rejected. {top}s and {middle}s: the plain cutoff rule "
                 f"({settings.main_cutoff}, then {settings.fallback_cutoff}; children at {settings.child_cutoff}) "
                 f"plus the parents of every matched {checked}"),
        "band": [low, high],
        "organizations": len(orgs), "texts": len(units),
        "mapping_status": orgs["mapping_status"].value_counts().to_dict(),
        "funding_share_by_status": by_status.round(4).to_dict(),
        "matched_orgs_by_deepest_level": org_reach.value_counts().to_dict(),
        "matched_funding_share_by_deepest_level": by_reach.round(4).to_dict(),
        "paths": len(funding),
        "paths_by_deepest_level": paths["deepest_match"].value_counts().to_dict(),
        "paths_not_recommended": int(funding["not_recommended"].sum()),
        "funding_fraction_max_deviation_from_1": float((org_totals - 1).abs().max()),
        "checker_answers": {
            "band_pairs": len(checks), "band_pairs_unanswered": len(unanswered),
            "texts_in_band": int(checks[UNIT_ID].nunique()),
            "texts_unanswered": int(unanswered[UNIT_ID].nunique()),
            "orgs_touched": int(units.loc[units[UNIT_ID].isin(unanswered[UNIT_ID]), "uid"].nunique())},
        "deepest_level": deepest if has_deepest_scores else f"missing: no {deepest} scores, so paths stop at {checked}s",
        "deepest_cutoff": settings.deepest_cutoff,
        "text_counts": settings.text_counts,
        "funding_split": (f"per text, equally across its {top}s, then {middle}s, then {checked}s; a text stopping at a "
                          f"{top} or {middle} keeps its share there; {deepest}s share their {checked}'s fraction equally"),
        "stopped_lines": "stay where they stopped" if settings.stopped_line_cutoff is None else moved,
    }


# ---------------------------------------------------------------------------
# The whole export
# ---------------------------------------------------------------------------

def build_export(orgs: pd.DataFrame, units: pd.DataFrame, nodes: pd.DataFrame, deepest_entries: pd.DataFrame,
                 scores: pd.DataFrame, checks: pd.DataFrame, deepest_scores: pd.DataFrame | None,
                 run_name: str, checker_name: str, settings: MappingSettings) -> tuple[dict[str, pd.DataFrame], dict]:
    """
    Build every export table from stored scores and checker answers.

    Parameters:
        orgs, units: From inputs.build_inputs.
        nodes, deepest_entries: From taxonomy.load_nodes and taxonomy.load_deepest.
        scores: Jev's full pass, one row per (text, entry) with activity_id, node_id and prob. It must hold
            every score from ``settings.lowest_cutoff`` up.
        checks: The checker's answers, one row per listed (text, entry), with activity_id, node_id, prob, answer,
            answered (False: no answer, counted as no) and reason.
        deepest_scores: Jev's deep pass, with activity_id, the level columns, the deepest level and prob.
            None when it has not been run: the paths then stop at the checked level.
        run_name: Named in the dashboard's evidence as the source.
        checker_name: The checker's version and model, for the summary.
        settings: The taxonomy's settings.

    Returns:
        tables: one table per name in ``settings.export_files``.
        summary: the rule and the counts, for run.json.
    """
    # how much each text counts in the funding split
    units = units.reset_index(drop=True)
    kind = units["prominence"].where(units["unit_kind"] != "description", "description")
    units["count"] = kind.map(settings.text_counts)
    if units["count"].isna().any():
        raise ValueError(f"text_counts has no count for {sorted(kind[units['count'].isna()].astype(str).unique())}")

    # scores and answers that can change a match
    scores = scores.loc[scores["prob"] >= settings.lowest_cutoff, [UNIT_ID, "node_id", "prob"]]
    low, high = settings.check_band
    checks = checks[(checks["prob"] >= low) & (checks["prob"] < high)]
    n_unanswered = int((~checks["answered"]).sum())
    if n_unanswered:
        print(f"WARNING: {n_unanswered:,} of {len(checks):,} pairs in the band have no checker answer and count "
              "as not matched")

    # each text's paths
    d = score_matrix(nodes, units, scores, settings)
    matched = three_zone_rule(d, checker_yes(d, checks, settings), settings)
    text_paths = deepest_paths(d, matched, settings)
    scores_with_paths = scores.merge(nodes[["node_id", "level", *settings.levels]], on="node_id")
    text_paths = move_stopped_lines(text_paths, units, scores_with_paths, settings)
    text_paths = add_deepest(text_paths, deepest_scores, settings)
    text_paths["not_recommended"] = not_recommended_flag(text_paths, nodes, deepest_entries, settings)

    # each organization's paths and funding
    org = org_paths_with_funding(text_paths, units, settings)
    org["not_recommended"] = not_recommended_flag(org, nodes, deepest_entries, settings)
    names = orgs.set_index("uid")["Organization"]
    funding, paths = funding_and_path_tables(org, names, settings)
    orgs = orgs.assign(mapping_status=mapping_status(orgs, units, funding["id"]))

    tables = {"funding": funding, "paths": paths, "text_paths": text_paths.merge(units[[UNIT_ID, "uid"]], on=UNIT_ID),
              "orgs": orgs,
              **dashboard_tables(org, names, text_paths, units, checks, nodes, deepest_entries, orgs, run_name,
                                 settings)}
    return tables, export_summary(tables, units, checks, deepest_scores is not None, checker_name, settings)


def write_export(tables: dict[str, pd.DataFrame], folder: Path, settings: MappingSettings) -> None:
    """Write each table to its file in ``folder``: .csv or .parquet, as named in ``settings.export_files``."""
    for name, table in tables.items():
        file = Path(folder) / settings.export_files[name]
        file.parent.mkdir(parents=True, exist_ok=True)
        if file.suffix == ".csv":
            table.to_csv(file, index=False)
        else:
            table.to_parquet(file, index=False)
        print(f"Wrote {len(table):,} rows to {file}")
