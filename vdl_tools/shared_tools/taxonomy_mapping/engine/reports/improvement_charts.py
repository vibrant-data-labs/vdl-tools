"""
Charts of Report 4
==================

- ``stop_chart``     where organizations' work stops, and why.
- ``overlap_chart``  pairs of entries that match the same texts.

Moved from oneearth/jev/solutions/improvement_report.py.
"""

import json

import altair as alt
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

# For top-level entries without a color in settings.label_colors: dark enough to read, unlike the bars' colors
OTHER_LABEL_COLORS = ["#b45309", "#9d174d", "#4b5563", "#0f766e"]


def label_colors(stops: pd.DataFrame, settings: MappingSettings) -> dict[str, str]:
    """Each top-level entry's label color; the entry with the most stops comes first."""
    top_names = stops.groupby(settings.top_level)["n"].sum().sort_values(ascending=False).index.tolist()
    others = iter(OTHER_LABEL_COLORS * len(top_names))
    return {name: settings.label_colors.get(name) or next(others) for name in top_names}


def stop_chart(stops: pd.DataFrame, reason_colors: dict[str, str], settings: MappingSettings) -> alt.HConcatChart:
    """
    Organizations that stop at each middle entry, by reason: how many (left), and as a share of all organizations
    matched to the entry (right).

    Parameters:
        stops: One row per middle entry and reason, with n (organizations), total (all organizations matched to the
            entry) and label (the entry's name with its number of stops).
        reason_colors: Each reason's color, in the order the bars stack.
        settings: The taxonomy's settings.
    """
    top, middle, _ = settings.levels
    colors, reasons = label_colors(stops, settings), list(reason_colors)
    # entries are grouped by their top-level entry, the most stops first
    rows = stops.groupby(["label", top], as_index=False)["n"].sum()
    rows["top_rank"] = rows[top].map(list(colors).index)
    rows = rows.sort_values(["top_rank", "n"], ascending=[True, False])
    order = rows["label"].tolist()
    # Vega colors axis labels with an expression: one test per label
    label_color = "'#1d2330'"
    for label, top_name in zip(rows["label"], rows[top]):
        label_color = f"datum.value === {json.dumps(label)} ? '{colors[top_name]}' : {label_color}"

    share = stops["n"] / stops["total"]
    count_text = stops[middle] + ": " + stops["n"].astype(str)
    stops = stops.assign(
        rank=stops["reason"].map(reasons.index), share=share,
        count_tip=count_text + " organizations, " + stops["reason"],
        share_tip=count_text + " of " + stops["total"].map("{:,}".format) + f" organizations in the {middle} ("
        + (100 * share).round(1).astype(str) + "%), " + stops["reason"])
    height = 24 * len(order)
    color = alt.Color("reason:N", sort=reasons, title=None,
                      scale=alt.Scale(domain=reasons, range=list(reason_colors.values())),
                      legend=alt.Legend(orient="bottom", columns=2, labelLimit=360))
    base = alt.Chart(stops).mark_bar()
    counts = base.encode(
        y=alt.Y("label:N", title=None, sort=order,
                axis=alt.Axis(labelLimit=500, labelFontSize=12, labelColor=alt.ExprRef(label_color))),
        x=alt.X("n:Q", title=f"organizations whose work stops at the {middle}", stack=True),
        color=color, order=alt.Order("rank:Q"), description="count_tip:N")
    shares = base.encode(
        y=alt.Y("label:N", sort=order, axis=alt.Axis(labels=False, ticks=False, title=None)),
        x=alt.X("share:Q", stack=True, axis=alt.Axis(format="%"),
                title=f"share of all organizations matched to the {middle}"),
        color=color, order=alt.Order("rank:Q"), description="share_tip:N")
    # each bar's total at its end, so the counts read without hovering
    totals = alt.Chart(stops.groupby("label", as_index=False)[["n", "share"]].sum()).mark_text(
        align="left", dx=4, fontSize=11, aria=False).encode(y=alt.Y("label:N", sort=order))
    left = alt.layer(counts, totals.encode(x="n:Q", text=alt.Text("n:Q", format=",")))
    right = alt.layer(shares, totals.encode(x="share:Q", text=alt.Text("share:Q", format=".0%")))
    return alt.hconcat(left.properties(width=420, height=height), right.properties(width=220, height=height), spacing=12)


def overlap_chart(pairs: pd.DataFrame, settings: MappingSettings) -> alt.Chart:
    """Pairs of checked-level entries that share texts: the share of the smaller one's texts the other matches too."""
    _, middle, checked = settings.levels
    order = pairs["label"].tolist()
    kinds = [f"same {middle}", f"different {middle}s"]
    return alt.Chart(pairs).mark_bar().encode(
        y=alt.Y("label:N", title=None, sort=order, axis=alt.Axis(labelLimit=620, labelFontSize=11)),
        x=alt.X("inside:Q", title=f"share of the smaller {checked}'s texts also matched to the other",
                axis=alt.Axis(format="%"), scale=alt.Scale(domain=[0, 1])),
        color=alt.Color("where:N", title=None, sort=kinds, scale=alt.Scale(domain=kinds, range=["#3b6ea5", "#e0a040"]),
                        legend=alt.Legend(orient="bottom")),
        description="tip:N").properties(width=300, height=22 * len(order))
