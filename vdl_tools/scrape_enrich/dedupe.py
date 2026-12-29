"""Merge the rows that describe one organization into one row.

Sources list one organization more than once: the same company twice in Netzero Insights, an organization
in two sources, a charity filing under a new EIN. ``merge_rows`` takes one merge key per row and returns one
row per key. It is the general part of the education tracker's ``clean_and_deduplicate`` and ``custom_agg``
(ed_tracker ``cleaning/entity_filters.py``), with the column lists as arguments and nothing about one
project's columns inside (D1, VIB-241). Which rows share a key is the caller's rule.

For each group of rows that share a key:

- every column not listed below takes the first value that is not missing, in the order of ``df``: the
  caller puts first the row whose name, website and text the merged row keeps;
- ``funding_cols`` take the larger value (``max``), so two sources reporting the same dollars are not
  counted twice; ``funding`` gives the caller's own figures for a group instead, when it counts the money
  another way;
- ``combine_cols`` take every value of the group's rows, lists or single values, once each, in the order
  they first appear;
- ``merged_uids`` lists the ids of the rows the merged row absorbed, so its lineage is kept.

A row whose key no other row shares is returned as it is, with an empty ``merged_uids``.
"""

import pandas as pd

MERGED_UIDS = "merged_uids"


def _is_missing(value):
    return value is None or (pd.api.types.is_scalar(value) and pd.isna(value))


def _values(value):
    """A cell's values as a list: a list (or array) as it is, a single value alone, a missing one as none."""
    if hasattr(value, "tolist") and not isinstance(value, str):
        value = value.tolist()
    if isinstance(value, (list, tuple, set)):
        return [v for v in value if not _is_missing(v)]
    return [] if _is_missing(value) or value == "" else [value]


def combined(cells):
    """Every value of ``cells`` once, in the order they first appear (values may be unhashable, as dicts)."""
    out = []
    for cell in cells:
        for value in _values(cell):
            if value not in out:
                out.append(value)
    return out


def merge_group(group, id_col, funding_cols=(), combine_cols=(), funding=None):
    """One row from ``group`` (see the module docstring); ``funding`` maps funding columns to the group's own
    figures."""
    row = {}
    for col in group.columns:
        if col in combine_cols:
            row[col] = combined(group[col])
        elif col in funding_cols:
            own = None if funding is None else funding.get(col)
            numbers = pd.to_numeric(group[col], errors="coerce")
            row[col] = own if own is not None else numbers.max(skipna=True)
        else:
            row[col] = next((v for v in group[col] if not _is_missing(v)), group[col].iloc[0])
    earlier = combined(group[MERGED_UIDS]) if MERGED_UIDS in group.columns else []
    row[MERGED_UIDS] = combined([earlier, [str(u) for u in group[id_col].iloc[1:]]])
    return row


def merge_rows(df, keys, id_col="uid", funding_cols=(), combine_cols=(), funding=None):
    """One row per merge key.

    Parameters
    ----------
    df : pandas.DataFrame
        The rows, in the order whose first row wins each group's other columns.
    keys : sequence
        One merge key per row of ``df``, in its order; rows that share a key are merged.
    id_col : str, default "uid"
        The id of each row, listed in ``merged_uids`` when its row is absorbed.
    funding_cols : sequence of str
        Columns of money, merged with ``max`` unless ``funding`` has the group.
    combine_cols : sequence of str
        Columns whose values are combined (lists of investors, donors, tags).
    funding : dict, optional
        Merge key -> {funding column: value}: a group's own money, for a caller that counts it another way
        (each of its rounds once, say).

    Returns
    -------
    pandas.DataFrame
        One row per key, in the order each key first appears, with ``merged_uids``; the index is the first
        row's.
    """
    keys = pd.Series(list(keys), index=df.index)
    if len(keys) != len(df):
        raise ValueError("merge_rows needs one key per row")
    funding_cols = [c for c in funding_cols if c in df.columns]
    combine_cols = [c for c in combine_cols if c in df.columns]
    out = df[~keys.duplicated()].copy()
    if MERGED_UIDS not in out.columns:
        out[MERGED_UIDS] = [[] for _ in range(len(out))]
    shared = keys.duplicated(keep=False)
    for key, group in df[shared].groupby(keys[shared], sort=False):
        row = merge_group(group, id_col, funding_cols, combine_cols, (funding or {}).get(key))
        for col, value in row.items():
            out.at[group.index[0], col] = value
    return out
