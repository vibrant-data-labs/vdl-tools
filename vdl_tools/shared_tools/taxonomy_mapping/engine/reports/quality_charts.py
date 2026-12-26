"""
The charts of Report 3's folded sections
=======================================

Each takes a finished table and keeps its row order. Hovering a mark shows its "tip". Moved from
oneearth/jev/solutions/quality_report.py.
"""

import altair as alt
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.measures import BY_COUNT, BY_FUNDING

BLUE, GREY, INK = "#3b6ea5", "#9aa5b1", "#1d2330"
PANELS = {"precision": "precision: matches that are right", "recall": "recall: right matches found"}
DEPTH_COLORS = ["#1c5cab", "#7fb0ea", "#c9dff7", "#e4e4e1"]                  # measures.depth_outcomes, in order
REACH_BINS = {"no organizations": "#c0504d", "1 to 9": "#e8c48a", "10 to 99": "#8fb3d9", "100 or more": BLUE}
GROUP_COLORS = ["#1b9e77", "#d95f02", "#7570b3", "#e7298a", "#66a61e", "#1f78b4", "#a6761d", "#666666"]


def in_order(column: pd.Series) -> list:
    """A column's values, each once, in row order."""
    return list(dict.fromkeys(column))


def range_text(lo: pd.Series, hi: pd.Series, form: str = "{:.1f}") -> pd.Series:
    """' (range 81.2 to 90.4' for each row, without its closing bracket."""
    return " (range " + lo.map(form.format) + " to " + hi.map(form.format)


# ---------------------------------------------------------------------------
# Precision and recall: a dot with its 95% range
# ---------------------------------------------------------------------------

def change_chart(table: pd.DataFrame, name: str) -> alt.Chart:
    """The change in precision and recall at each level, in points, with 95% ranges. ``name`` says what changed."""
    table = table.assign(panel=table["measure"].map(PANELS), name=name,
                         tip=table["level"] + " " + table["measure"] + f", {name}: " + table["change"].map("{:+.1f}".format)
                         + " points" + range_text(table["change_lo"], table["change_hi"], "{:+.1f}") + ")")
    base = alt.Chart().encode(y=alt.Y("name:N", title=None, axis=alt.Axis(labelLimit=260)), description="tip:N")
    zero = alt.Chart().mark_rule(color="#888", aria=False).encode(x=alt.datum(0))
    bars = base.mark_rule(strokeWidth=2, color=BLUE).encode(
        x=alt.X("change_lo:Q", title="change, percentage points"), x2="change_hi:Q")
    dots = base.mark_point(filled=True, size=60, color=BLUE).encode(x="change:Q")
    return alt.layer(zero, bars, dots, data=table).properties(width=230, height=40).facet(
        row=alt.Row("level:N", title=None, sort=in_order(table["level"]),
                    header=alt.Header(labelAngle=0, labelOrient="top", labelAnchor="start", labelFontWeight="bold")),
        column=alt.Column("panel:N", title=None))


def kind_chart(table: pd.DataFrame, axis_min: float) -> alt.Chart:
    """Precision and recall by kind of text ("label"), colored by how the texts are grouped ("grouping")."""
    order, groupings = in_order(table["label"]), in_order(table["grouping"])
    table = table.assign(panel=table["measure"].map(PANELS),
                         tip=table["label"] + ", " + table["measure"].map(PANELS) + ": " + table["value"].map("{:.1f}".format)
                         + "%" + range_text(table["lo"], table["hi"]) + ")")
    color = alt.Color("grouping:N", title=None, sort=groupings,
                      scale=alt.Scale(domain=groupings, range=[BLUE, "#c27c2c", "#7a7a7a"]),
                      legend=alt.Legend(orient="bottom", labelLimit=320))
    base = alt.Chart().encode(y=alt.Y("label:N", title=None, sort=order, axis=alt.Axis(labelLimit=260)),
                              color=color, description="tip:N")
    x = alt.X("lo:Q", title="percent", scale=alt.Scale(domain=[axis_min, 100], zero=False))
    bars = base.mark_rule(strokeWidth=2).encode(x=x, x2="hi:Q")
    dots = base.mark_point(filled=True, size=70, opacity=1).encode(x="value:Q")
    text = base.mark_text(dy=-10, fontSize=11, color=INK, aria=False).encode(
        x="value:Q", text=alt.Text("value:Q", format=".1f"))
    return alt.layer(bars, dots, text, data=table).properties(width=260, height=34 * len(order)).facet(
        column=alt.Column("panel:N", title=None))


def group_scatter(table: pd.DataFrame, axis_min: float, group_word: str) -> alt.Chart:
    """
    Precision against recall per top-level entry. The bigger the dot, the more right matches in the sample.

    ``table`` has one row per "group": precision, recall, their ranges (p_lo, p_hi, r_lo, r_hi), n_right, thin
    (too few to read: an open dot without ranges) and tip.
    """
    table = table[(table["precision"] >= axis_min) & (table["recall"] >= axis_min)]
    readable = table[~table["thin"]]
    names = table.sort_values("n_right", ascending=False)["group"].tolist()     # legend: most matches first
    scale = alt.Scale(domain=[axis_min, 100])
    x = alt.X("recall:Q", title="recall: right matches found (%)", scale=scale)
    y = alt.Y("precision:Q", title="precision: matches that are right (%)", scale=scale)
    color = alt.Color("group:N", sort=names, title=group_word, scale=alt.Scale(domain=names, range=GROUP_COLORS),
                      legend=alt.Legend(orient="right", labelLimit=260, symbolType="circle", symbolSize=120,
                                        symbolOpacity=1, labelFontSize=12))
    size = alt.Size("n_right:Q", title="correct matches", scale=alt.Scale(range=[40, 700], zero=True),
                    legend=alt.Legend(orient="right"))
    # the first layer sets each axis's scale, so the range bars carry the axis domains themselves
    y_bars = alt.Chart(readable).mark_rule(opacity=0.45).encode(
        x=x, y=alt.Y("p_lo:Q", scale=scale), y2="p_hi:Q", color=color, description="tip:N")
    x_bars = alt.Chart(readable).mark_rule(opacity=0.45).encode(
        y=y, x=alt.X("r_lo:Q", scale=scale), x2="r_hi:Q", color=color, description="tip:N")
    dots = alt.Chart(readable).mark_circle(opacity=0.9).encode(x=x, y=y, color=color, size=size, description="tip:N")
    open_dots = alt.Chart(table[table["thin"]]).mark_point(filled=False, strokeWidth=2).encode(
        x=x, y=y, color=color, size=size, description="tip:N")
    return alt.layer(y_bars, x_bars, dots, open_dots).properties(width=440, height=380)


# ---------------------------------------------------------------------------
# Shares: stacked bars
# ---------------------------------------------------------------------------

def outcome_chart(table: pd.DataFrame, colors: list[str], width: int, row_height: int, height: int | None = None,
                  legend_columns: int | None = None) -> alt.Chart:
    """
    Where the mapping ends: one stacked bar per "group", in row order.

    Parameters:
        table: From measures.shares, with a "group" column. One panel per weight, if there are two.
        colors: One color per outcome, in the order of "rank".
        width: Of one panel.
        row_height: Of one bar; ``height`` sets the whole panel's height instead.
        legend_columns: For long outcome names.
    """
    order = in_order(table["group"])
    outcomes = in_order(table.sort_values("rank", kind="stable")["outcome"])
    table = table.assign(tip=table["group"] + ": " + table["outcome"] + ", "
                         + (100 * table["share"]).map("{:.1f}".format) + "%")
    several = table["weight"].nunique() > 1
    legend = {"title": None, "orient": "bottom"}
    if legend_columns:
        legend |= {"columns": legend_columns, "labelLimit": 300}
    chart = alt.Chart(table).mark_bar().encode(
        y=alt.Y("group:N", title=None, sort=order, axis=alt.Axis(labelLimit=320)),
        x=alt.X("share:Q", title=None if several else "share of organizations", axis=alt.Axis(format="%"), stack="normalize"),
        color=alt.Color("outcome:N", sort=outcomes, scale=alt.Scale(domain=outcomes, range=colors[:len(outcomes)]),
                        legend=alt.Legend(**legend)),
        order=alt.Order("rank:Q"), description="tip:N",
    ).properties(width=width, height=height or row_height * len(order))
    if not several:
        return chart
    return chart.facet(column=alt.Column("weight:N", title=None, sort=[BY_COUNT, BY_FUNDING]))


def reach_chart(table: pd.DataFrame) -> alt.Chart:
    """Each level's entries by how many organizations the mapping puts there ("bin")."""
    order = in_order(table["level label"])
    bins = list(REACH_BINS)
    return alt.Chart(table).mark_bar().encode(
        y=alt.Y("level label:N", title=None, sort=order, axis=alt.Axis(labelLimit=320)),
        x=alt.X("entries:Q", title="share of the level's entries", axis=alt.Axis(format="%"), stack="normalize"),
        color=alt.Color("bin:N", sort=bins, title="organizations matched",
                        scale=alt.Scale(domain=bins, range=list(REACH_BINS.values())), legend=alt.Legend(orient="bottom")),
        order=alt.Order("rank:Q"), description="tip:N",
    ).properties(width=420, height=28 * len(order))
