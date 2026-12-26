"""
Load a taxonomy workbook and build Jev's questions
==================================================

- ``load_nodes``          the levels every text is asked about, one row per entry.
- ``load_deepest``        the deepest level, one row per (parent, entry), with its question.
- ``add_question_text``   the question for each entry of ``load_nodes``.
- ``build_question_sets`` those questions as the sets Jev is sent, one per request.

Moved from oneearth/jev/solutions/oe_jev.py, with what Drawdown's version needs. The wording of a
question set is part of the prompt cache's key, so any change to it means paying for the scores again.
"""

import json
from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

# Jev takes at most about this many tokens of questions in one request
MAX_REQUEST_TOKENS = 64_000

# The sentence added to a parent's question when its children are given as "examples". Written for One
# Earth's next run (Eric, 2026-12-18): examples widen the entry, and leaving them out doesn't narrow it.
CHILDREN_AS_EXAMPLES = (
    "Examples of the work it covers: {examples}. These are examples, not a complete list: "
    "they show how wide the {level} is. Work that fits the definition counts whether or not it is one of them.")


# ---------------------------------------------------------------------------
# The workbook
# ---------------------------------------------------------------------------

def read_sheet(taxonomy_file: Path, sheet: str) -> pd.DataFrame:
    """Read one sheet, without the rows marked ``Exclude = 1`` (if it has that column)."""
    df = pd.read_excel(taxonomy_file, sheet_name=sheet)
    if "Exclude" in df.columns:
        df = df[df["Exclude"].fillna(0) != 1]
    return df.copy()


def clean_names(df: pd.DataFrame, name_columns: list[str], settings: MappingSettings) -> pd.DataFrame:
    """
    Strip the name columns and add ``not_recommended``.

    An entry is flagged by the workbook's own column or, in older workbooks, when its name or the
    name of any entry above it ends in the mark. The mark is taken off the names.
    """
    df = df.copy()
    column, mark = settings.not_recommended_column, settings.not_recommended_mark
    df["not_recommended"] = False
    if column and column in df.columns:
        df["not_recommended"] = pd.to_numeric(df[column], errors="coerce").fillna(0).eq(1)
    for col in name_columns:
        df[col] = df[col].astype(str).str.strip()
        if mark:
            df["not_recommended"] |= df[col].str.endswith(mark)
            df[col] = df[col].str.rstrip(mark).str.strip()
    return df


def id_prefixes(taxonomy_file: Path, settings: MappingSettings) -> tuple[str, str]:
    """The workbook's two id prefixes; stops on a workbook that has none."""
    name = Path(taxonomy_file).name
    if name not in settings.id_prefixes:
        raise ValueError(f"{name!r} has no id prefixes; add it to id_prefixes in the settings")
    return settings.id_prefixes[name]


def load_nodes(taxonomy_file: Path, settings: MappingSettings) -> pd.DataFrame:
    """
    Load the levels every text is asked about, one row per entry.

    Excluded rows are dropped with everything under them. Stops if an entry has no definition or a
    path repeats.

    Returns:
        DataFrame with node_id, level, name, one path column per level (None below the entry's own
        level), Definition and not_recommended.
    """
    levels = settings.levels
    frames = []
    for i, level in enumerate(levels):
        path_columns = levels[: i + 1]
        df = clean_names(read_sheet(taxonomy_file, settings.level_sheets[level]), path_columns, settings)
        df["Definition"] = df["Definition"].astype(str).str.strip()
        df["level"] = level
        df["name"] = df[level]
        frames.append(df[["level", "name", *path_columns, "Definition", "not_recommended"]])

    nodes = pd.concat(frames, ignore_index=True)
    nodes = nodes.astype({c: "object" for c in levels})
    nodes[levels] = nodes[levels].where(nodes[levels].notna(), None)

    if nodes["Definition"].isin(["", "nan"]).any():
        raise ValueError("Taxonomy entries without a definition")
    if nodes.duplicated(subset=["level", *levels]).any():
        raise ValueError("Duplicate taxonomy paths")

    # drop entries whose parent is excluded or missing, level by level from the top
    for i, level in enumerate(levels[1:], start=1):
        parents = nodes.loc[nodes["level"] == levels[i - 1], levels[:i]]
        rows = nodes[nodes["level"] == level]
        has_parent = rows[levels[:i]].merge(parents, how="left", indicator=True)["_merge"].eq("both").to_numpy()
        if not has_parent.all():
            print(f"Dropping {int((~has_parent).sum())} {level} entries whose parent is excluded or missing")
            nodes = nodes.drop(rows.index[~has_parent])
    nodes = nodes.reset_index(drop=True)

    prefix = id_prefixes(taxonomy_file, settings)[0]
    nodes.insert(0, "node_id", [f"{prefix}{i:03d}" for i in range(len(nodes))])
    return nodes


def load_deepest(taxonomy_file: Path, nodes: pd.DataFrame, settings: MappingSettings) -> pd.DataFrame:
    """
    Load the deepest level, one row per (parent, entry), with its question.

    Stops if an entry has no definition, or if its parent is not in ``nodes``: such an entry could
    never be asked about.

    Returns:
        DataFrame with the id column named in the settings, the path columns, the deepest level's
        name column, Definition (its own), not_recommended and question.
    """
    levels, deepest = settings.levels, settings.deepest_level
    df = pd.concat([read_sheet(taxonomy_file, sheet) for sheet in settings.deepest_sheets], ignore_index=True)
    # its own name and definition, under the names the outputs use
    df[deepest] = df[settings.deepest_name_column]
    df["Definition"] = df[settings.deepest_definition_column].astype(str).str.strip()
    df = clean_names(df, [*levels, deepest], settings)
    df.loc[df[deepest].isin(settings.recommended_exceptions), "not_recommended"] = False
    df = df[[*levels, deepest, "Definition", "not_recommended"]]
    df = df.drop_duplicates(subset=[*levels, deepest]).reset_index(drop=True)

    # every entry must sit under a parent that is asked about, spelled the same way
    parents = nodes.loc[nodes["level"] == settings.checked_level, levels]
    has_parent = df[levels].merge(parents, how="left", indicator=True)["_merge"].eq("both").to_numpy()
    if not has_parent.all():
        missing = df.loc[~has_parent, levels].drop_duplicates()
        raise ValueError(f"{deepest} rows whose {settings.checked_level} is not in the taxonomy:\n{missing}")
    if df["Definition"].isin(["", "nan"]).any():
        raise ValueError(f"{deepest} entries without a definition")

    prefix = id_prefixes(taxonomy_file, settings)[1]
    df.insert(0, settings.deepest_id_column, [f"{prefix}{i:04d}" for i in range(len(df))])
    df["question"] = [settings.deepest_question.format(level=deepest, name=row[deepest],
                                                       solution=row[settings.checked_level],
                                                       definition=row["Definition"])
                      for _, row in df.iterrows()]
    return df


# ---------------------------------------------------------------------------
# Questions
# ---------------------------------------------------------------------------

def question_text(node: pd.Series, settings: MappingSettings) -> str:
    """The question for one entry, naming the entries above it."""
    levels = settings.levels
    above = [f'{level} "{node[level]}"' for level in levels[: levels.index(node["level"])]]
    parent = f" (within {', '.join(above)})" if above else ""
    return settings.question.format(level=node["level"], name=node["name"], parent=parent,
                                    definition=node["Definition"])


def add_question_text(nodes: pd.DataFrame, settings: MappingSettings,
                      deepest: pd.DataFrame | None = None) -> pd.DataFrame:
    """
    Add ``question``, ``criteria_true`` and ``criteria_false`` to each entry.

    Parameters:
        nodes: From load_nodes.
        settings: The taxonomy's settings.
        deepest: From load_deepest. Needed only when Jev is given the children as examples.
    """
    levels = settings.levels
    out = nodes.copy()
    out["question"] = [question_text(node, settings) for _, node in out.iterrows()]
    out["criteria_true"] = None
    out["criteria_false"] = None

    if settings.children_in_question["jev"] == "complete list":
        raise NotImplementedError("Jev's wording for children as a complete list has not been written yet")

    # each parent's children, named as examples at the end of its question
    if settings.children_in_question["jev"] == "examples":
        if deepest is None:
            raise ValueError("Jev's questions name the children as examples, so they need deepest=...")
        children = deepest.groupby(levels, sort=False)[settings.deepest_level].apply("; ".join).rename("children")
        out = out.join(children, on=levels)
        has = (out["level"] == settings.checked_level) & out["children"].notna()
        out.loc[has, "question"] = [
            question + " " + CHILDREN_AS_EXAMPLES.format(examples=names, level=settings.checked_level)
            for question, names in zip(out.loc[has, "question"], out.loc[has, "children"])]
        out = out.drop(columns="children")

    # changes to single entries, stopping on a name that is not in the taxonomy
    for (level, name), change in settings.entry_changes.items():
        hit = out.index[(out["level"] == level) & (out["name"] == name)]
        if len(hit) != 1:
            raise ValueError(f"entry_changes: {level} {name!r} matches {len(hit)} entries")
        if "condition" in change:
            out.at[hit[0], "question"] += " " + change["condition"]
        if "criteria" in change:
            out.at[hit[0], "criteria_true"] = change["criteria"]["true"]
            out.at[hit[0], "criteria_false"] = change["criteria"]["false"]
    return out


def yes_no_question(instructions: str, criteria: dict | None = None) -> dict:
    """One yes/no question in the format Jev's gateway reads (its type is called "noul")."""
    question = {"type": "noul", "instructions": instructions}
    if criteria is not None:
        question["criteria"] = dict(criteria)
    return question


def request_group(node: pd.Series, settings: MappingSettings) -> str:
    """Which request carries an entry's question."""
    groups = settings.request_groups
    if groups is None:
        return "all"
    if node["level"] != settings.checked_level:
        return next(iter(groups))       # the first group also carries the levels above
    for group, top_entries in groups.items():
        if node[settings.top_level] in top_entries:
            return group
    raise ValueError(f"{settings.top_level} {node[settings.top_level]!r} is in no request group")


def build_question_sets(nodes: pd.DataFrame, settings: MappingSettings) -> dict[str, dict[str, dict]]:
    """
    The questions from ``add_question_text`` as ``{request group: {node_id: question}}``.

    Stops if a group is too big for one Jev request.
    """
    sets = {group: {} for group in (settings.request_groups or ["all"])}
    for _, node in nodes.iterrows():
        criteria = None
        if node["criteria_true"] is not None:
            criteria = {"true": node["criteria_true"], "false": node["criteria_false"]}
        sets[request_group(node, settings)][node["node_id"]] = yes_no_question(node["question"], criteria)
    for group, questions in sets.items():
        tokens = question_set_tokens(questions)
        if tokens > MAX_REQUEST_TOKENS:
            raise ValueError(f"Request group {group!r} has about {tokens:,} tokens of questions; Jev takes "
                             f"{MAX_REQUEST_TOKENS:,}. Split it with request_groups in the settings.")
    return sets


def question_set_tokens(question_set: dict) -> int:
    """A high estimate of a question set's tokens: its characters / 4 (about 40% too high on Drawdown)."""
    return len(json.dumps(question_set)) // 4
