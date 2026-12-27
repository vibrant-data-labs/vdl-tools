"""
The Tuning Report's charts
==========================

Plain HTML bars and dots, so they fit any screen. Every chart shows its numbers on hover.
"""

import math

import numpy as np
import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.reports.page_style import BLUE, DARK_INK, GREY, PALE, WHITE_INK, key

DARK_BLUE, RIGHT_COLOR, FIX_COLOR = "#1c5cab", "#9cc4f0", "#f4a582"
CHANGED_COLOR, LABELLER_COLOR, OTHER_COLOR, PLAIN_COLOR = "#f9d3c1", "#d9cdf0", "#eb6834", "#777"
SMALLEST_LABEL = 5                           # a part of a bar narrower than this has no words on it, in %

TUNING_STYLE = """<style>
.tiles b{white-space:nowrap}@media(max-width:1000px){.tiles b{font-size:25px}}
.zones{display:flex;gap:2px;height:74px;margin-top:10px}.zones.low{height:58px}
.zones div{border-radius:3px;padding:12px 14px;overflow:hidden}.zones b,.zones span{display:block;line-height:1.3}
.zones span{font-size:13px}.scale{position:relative;height:22px}
.scale s{position:absolute;top:2px;text-decoration:none;font-size:12px;color:#666;transform:translateX(-50%)}
.scale s:first-child{transform:none}.scale s:last-child{transform:translateX(-100%)}
.pair{display:grid;grid-template-columns:86px minmax(0,1fr) minmax(0,1fr);gap:4px 28px;align-items:center;margin:5px 0}
.pair.names{grid-template-columns:340px minmax(0,1fr) minmax(0,1fr)}.pair.head{font-size:13px;margin-top:12px}
.pair small{display:block;font-size:12px;color:#555;line-height:1.1}
.bar.slim{height:26px}.bar.mini{height:20px;margin:2px 0}
.bar.slim i,.bar.mini i{justify-content:flex-start;padding-left:8px;overflow:visible;white-space:nowrap}
.bar.mini i{padding-left:6px;font-size:12px}
table.wide{width:100%}table.wide th,table.wide td{vertical-align:top;padding:8px 10px 8px 0;font-size:14px}
table.wide td:first-child{font-weight:600}table.wide td.bars{width:13%}.open{color:#9a4a00}.done{color:#15703a}
.plot{position:relative;height:380px;margin:6px 14px 0 40px;border-left:1px solid #ccc}
.plot svg{position:absolute;inset:0;width:100%;height:100%;overflow:hidden}
.plot i{position:absolute;border-radius:50%;z-index:1}.plot u{position:absolute;left:0;right:0;border-top:1px solid #ececec}
.plot em{position:absolute;font-style:normal;font-size:12px;color:#666}
.plot em.y{left:-40px;transform:translateY(-50%)}.plot em.x{top:calc(100% + 5px);transform:translateX(-50%)}
.plot span{position:absolute;font-size:13px;white-space:nowrap;z-index:1;margin-left:-13px;transform:translate(-100%,-50%)}
.plot span.above{font-size:15px;font-weight:600;margin-left:0;transform:translate(-10px,-34px)}
.ranges{display:grid;grid-template-columns:minmax(0,1fr) 112px;gap:10px;align-items:center}
.ranges small.higher,.ranges small.lower{font-weight:600}.ranges .track{height:26px}
.ranges .range{top:12px}.ranges .dot{top:8px}.ranges .axis .track,.ranges .track.scale{border:0;height:16px;font-size:12px;color:#666}
.ax{font-size:13px;color:#444;margin:8px 0 0}.ax.right{text-align:right;margin-top:24px}
@media(max-width:760px){.pair{grid-template-columns:66px minmax(0,1fr) minmax(0,1fr);gap:4px 12px}
.pair.names{grid-template-columns:minmax(0,1fr) minmax(0,1fr)}.pair.names>span{grid-column:1/-1}
.zones{height:86px}.zones div{padding:8px 6px}.zones b,.zones span{font-size:12px}.zones.low div:first-child *{display:none}
.zones:not(.low) div:last-child{padding:8px 1px}.zones:not(.low) div:last-child b{font-size:9.5px;letter-spacing:-.4px}
.zones:not(.low) div:last-child span{display:none}
.ranges{grid-template-columns:minmax(0,1fr);gap:0}.ranges .scale s:last-child{display:none}.wideonly{display:none}.room .bar i:not(:first-child){font-size:0}
table.wide thead{display:none}table.wide tr{display:block;border-bottom:1px solid #ddd;padding:8px 0}
table.wide td,table.wide td.bars{display:block;width:auto;border:0;padding:2px 0}table.wide td:empty{display:none}
table.wide td:not(:first-child):not(:last-child)::before{content:attr(data-h) ": ";color:#555}}
</style>"""


# ---------------------------------------------------------------------------
# Jev's score from 0 to 1, cut into zones
# ---------------------------------------------------------------------------

def zone_bar(zones: list[tuple[float, float, str, str, str, str]], ticks: list[float], css: str = "") -> str:
    """One bar over Jev's score. zones: (from, to, color, ink, heading, smaller line)."""
    parts = "".join(f"<div style='width:{100 * (high - low):g}%;background:{color};color:{ink}'><b>{head}</b><span>{below}</span></div>"
                    for low, high, color, ink, head, below in zones)
    scale = "".join(f"<s style='left:{100 * tick:g}%'>{tick:g}</s>" for tick in ticks)
    return f"<div class='zones {css}'>{parts}</div><div class='scale'>{scale}</div>"


# ---------------------------------------------------------------------------
# Rows with two bars side by side
# ---------------------------------------------------------------------------

def share(value: float) -> list[tuple[float, str, str]]:
    """A bar of one percentage, for ``paired_bars``."""
    return [(value, f"{value:.0f}%", "")]


def paired_bars(label: str, left: str, right: str, rows: list[tuple], names: bool = False) -> str:
    """
    A small chart: one row per option, with two bars.

    Parameters:
        label, left, right: The headings of the names and of the two bars.
        rows: (name, highlighted?, parts of the left bar, parts of the right bar). A part is (width in %, words, color);
            without a color it is blue, dark in a highlighted row.
        names: Whether the names are long, and need a wide column.
    """
    def bar(parts, highlighted):
        html = ""
        for width, words, color in parts:
            fill, ink = color or (BLUE if highlighted else PALE), WHITE_INK if highlighted and not color else DARK_INK
            shown = words if width >= SMALLEST_LABEL or not color else ""
            html += f"<i data-tip='{words}' style='width:{width:.1f}%;background:{fill};color:{ink}'>{shown}</i>"
        return f"<div class='bar slim'>{html}</div>"
    css = "pair names" if names else "pair"
    html = f"<div class='{css} head'><span>{label}</span><b>{left}</b><b>{right}</b></div>"
    for name, highlighted, left_parts, right_parts in rows:
        name = f"<b>{name}</b>" if highlighted else name
        html += f"<div class='{css}'><span>{name}</span>{bar(left_parts, highlighted)}{bar(right_parts, highlighted)}</div>"
    return html


def range_rows(label: str, left: str, right: str, rows: list[tuple], start: float) -> str:
    """
    One row per option, with a dot and its 95% range for each of two percentages.

    Parameters:
        label, left, right: The headings of the names and of the two percentages.
        rows: (name, highlighted?, left, right), each side a (value, low, high, words under the number).
        start: Where the axis starts, in percent. It ends at 100.
    """
    def place(value):
        return 100 * (value - start) / (100 - start)

    def cell(side, color):
        value, low, high, words = side
        tip = f"{value:.1f}% (95% range {low:.1f} to {high:.1f})"
        return (f"<div class='ranges'><div class='track'><i class='range' style='left:{place(low):.1f}%;"
                f"width:{place(high) - place(low):.1f}%;background:{color}'></i><i class='dot' data-tip='{tip}' "
                f"style='left:{place(value):.1f}%;background:{color}'></i></div><span><b>{value:.0f}%</b> "
                f"<small class='{words.split()[0] if words else ''}'>{words}</small></span></div>")
    html = f"<div class='pair names head'><span>{label}</span><b>{left}</b><b>{right}</b></div>"
    for name, highlighted, left_side, right_side in rows:
        color, name = (BLUE, f"<b>{name}</b>") if highlighted else (PLAIN_COLOR, name)
        html += f"<div class='pair names'><span>{name}</span>{cell(left_side, color)}{cell(right_side, color)}</div>"
    ticks = "".join(f"<s style='left:{at}%;transform:translateX(-50%);text-decoration:none'>{start + (100 - start) * at / 100:.0f}%</s>"
                    for at in (0, 50, 100))
    scale = f"<div class='ranges'><div class='track scale'>{ticks}</div><span></span></div>"
    return html + f"<div class='pair names'><span></span>{scale}{scale}</div>"


def before_after(before: float, after: float) -> str:
    """Two small bars, one above the other, for a cell of the table of choices."""
    return "".join(f"<div class='bar mini'><i data-tip='{value:.1f}%' style='width:{value:.0f}%;background:{color};color:{DARK_INK}'>"
                   f"{value:.0f}%</i></div>" for value, color in ((before, PALE), (after, CHANGED_COLOR)))


def room_chart(levels: pd.DataFrame) -> str:
    """What a perfect check could still fix at each level. ``levels``: from tuning_measures.measure_levels."""
    rows = []
    for r in levels.itertuples():
        missed_in_band, missed_far = r.missed_in_band, r.right - r.found - r.missed_in_band
        of_right = [(100 * n / r.right, f"{100 * n / r.right:.0f}%", color) for n, color in
                    ((r.found, RIGHT_COLOR), (missed_in_band, FIX_COLOR), (missed_far, GREY)) if n]
        wrong_far = r.wrong - r.wrong_in_band
        of_made = [(100 * n / r.matched, f"{100 * n / r.matched:.0f}%", color) for n, color in
                   ((r.matched - r.wrong, RIGHT_COLOR), (r.wrong_in_band, FIX_COLOR), (wrong_far, GREY)) if n]
        rows.append((f"{r.level}s", False, of_right, of_made))
    return (key([("Right already", RIGHT_COLOR, ""), ("What a perfect check could still fix", FIX_COLOR, ""),
                 ("Out of its reach", GREY, "")])
            + "<div class='room'>" + paired_bars("Level", "Of the right matches: found, or missed",
                                                 "Of the matches made: right, or wrong", rows) + "</div>")


# ---------------------------------------------------------------------------
# Precision against recall
# ---------------------------------------------------------------------------

def best_rules(rules: pd.DataFrame, precision: str, recall: str) -> pd.DataFrame:
    """The rules that no other rule beats on both measures, the most recall first."""
    ordered = rules.sort_values(recall, ascending=False)
    best_so_far = ordered[precision].cummax().shift(fill_value=0)
    return ordered[ordered[precision] > best_so_far]


def scatter(rules: pd.DataFrame, bands: pd.DataFrame, points: list[tuple]) -> str:
    """
    Every option by its recall (across) and precision (up).

    Parameters:
        rules: The best rules without a checker, as a gray line; columns recall and precision.
        bands: The checker at each floor, as a blue line with dots; columns floor, recall and precision.
        points: The named dots: (recall, precision, size, color, hover text, words, "ring", "above" or "").
    """
    recalls = [*bands["recall"], *(p[0] for p in points)]
    precisions = [*bands["precision"], *(p[1] for p in points)]
    left, right = math.floor(min(recalls) / 5) * 5 - 15, min(100, math.ceil(max(recalls) / 5) * 5 + 5)
    bottom = math.floor(min(precisions) / 5) * 5 - 15

    def x(value):
        return 100 * (value - left) / (right - left)

    def y(value):
        return 100 * (100 - value) / (100 - bottom)

    def line(table, color):
        path = " ".join(f"{x(r):.2f},{y(p):.2f}" for r, p in zip(table["recall"], table["precision"]))
        return ("<svg viewBox='0 0 100 100' preserveAspectRatio='none'><polyline fill='none' "
                f"stroke='{color}' stroke-width='2' vector-effect='non-scaling-stroke' points='{path}'/></svg>")

    def dot(recall, precision, size, color, tip, words="", style=""):
        fill = f"#fff;border:3px solid {color}" if style == "ring" else color
        place = f"left:{x(recall):.2f}%;top:{y(precision):.2f}%"
        mark = (f"<i data-tip='{tip}' style='{place};width:{size}px;height:{size}px;margin:-{size / 2:g}px;"
                f"background:{fill}'></i>")
        return mark + (f"<span class='{style}' style='{place}'>{words}</span>" if words else "")

    near = rules[(rules["recall"] >= left - 2) & (rules["precision"] >= bottom - 3)]
    up = "".join(f"<u style='top:{y(v):.2f}%'></u><em class='y' style='top:{y(v):.2f}%'>{v}%</em>"
                 for v in np.arange(100, bottom - 1, -10))
    across = "".join(f"<em class='x' style='left:{x(v):.2f}%'>{v}%</em>" for v in np.arange(left, right + 1, 10))
    dots = "".join(dot(r.recall, r.precision, 9, BLUE,
                       f"Checker reads from {r.floor:g}: {r.precision:.0f}% right, {r.recall:.0f}% found") for r in bands.itertuples())
    return (f"<p class='ax'>&uarr; Of the matches made, how many are right</p><div class='plot'>{up}{across}"
            f"{line(near, '#999')}{line(bands, BLUE)}{dots}{''.join(dot(*p) for p in points)}</div>"
            "<p class='ax right'>Of the right matches, how many are found &rarr;</p>")
