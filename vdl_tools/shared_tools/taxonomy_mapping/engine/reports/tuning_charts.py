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
.bar.slim{height:26px}
.bar.slim i{justify-content:flex-start;padding-left:8px;overflow:visible;white-space:nowrap}
.mini{display:grid;grid-template-columns:34px minmax(0,1fr);align-items:center;margin:2px 0;font-size:12px}
.mini>div{position:relative;height:20px;background:#f6f7f9}.mini i{position:absolute;left:0;top:0;bottom:0;border-radius:0 2px 2px 0}
.mini u{position:absolute;top:6px;height:7px;border:solid;border-width:0 1px;text-decoration:none;opacity:.75}
.mini u::before{content:"";position:absolute;left:0;right:0;top:3px;height:1px;background:currentColor}
.mini.axis{margin:0;font-weight:400;color:#666}.mini.axis>div{display:flex;justify-content:space-between;background:none}
.mini.axis s{transform:none}
table.wide{width:100%}table.wide th,table.wide td{vertical-align:top;padding:8px 10px 8px 0;font-size:14px}
table.wide td:first-child{font-weight:600}table.wide td.bars{width:13%}.open{color:#9a4a00}.done{color:#15703a}
.plot{position:relative;height:380px;margin:6px 14px 0 40px;border-left:1px solid #ccc}
.plot.small{height:240px}
.plot svg{position:absolute;inset:0;width:100%;height:100%;overflow:hidden}
.plot i{position:absolute;border-radius:50%;z-index:1}.plot u{position:absolute;left:0;right:0;border-top:1px solid #ececec}
.plot em{position:absolute;font-style:normal;font-size:12px;color:#666}
.plot em.y{left:-40px;transform:translateY(-50%)}.plot em.x{top:calc(100% + 5px);transform:translateX(-50%)}
.plot em.bar{right:6px;top:4px;color:#2f6b2f;font-weight:600}
.plot b{position:absolute;font-size:12px;font-weight:500;z-index:1;transform:translate(-60%,6px)}
.plot b.before{transform:translate(calc(-100% - 8px),-50%)}.plot b.after{transform:translate(12px,-50%)}
.plot span{position:absolute;font-size:13px;white-space:nowrap;z-index:1;margin-left:-13px;transform:translate(-100%,-50%)}
.plot span.above{font-size:15px;font-weight:600;margin-left:0;transform:translate(-10px,-34px)}
.plot.small span.below{transform:translate(-100%,6px);margin-left:4px}
.plot span.today{font-weight:600}
.plot.small span.above{font-size:14px;transform:translate(-50%,-48px)}
.ranges{display:grid;grid-template-columns:minmax(0,1fr) 112px;gap:10px;align-items:center}
.ranges small.higher,.ranges small.lower{font-weight:600}.ranges .track{height:26px}
.ranges .range{top:12px}.ranges .dot{top:8px}.ranges .axis .track,.ranges .track.scale{border:0;height:16px;font-size:12px;color:#666}
.pair.three{grid-template-columns:86px minmax(0,2fr) minmax(0,1fr)}
.both .track{height:26px;margin:0 40px 0 8px}.both .dot{top:8px}.both .range{top:12px;opacity:1;background:#d5d9e0}
.both .track.scale{border:0;height:18px}.both .scale s{transform:translateX(-50%)}.both .now{background:#eef4fb;font-weight:700}
.both em{position:absolute;top:50%;font-style:normal;font-size:13px;white-space:nowrap;margin-left:9px;transform:translateY(-50%)}
.both em.l{margin-left:-9px;transform:translate(-100%,-50%)}
.ax{font-size:13px;color:#444;margin:8px 0 0}.ax.right{text-align:right;margin-top:24px}
@media(max-width:760px){.pair{grid-template-columns:66px minmax(0,1fr) minmax(0,1fr);gap:4px 12px}
.pair.three{grid-template-columns:54px minmax(0,2fr) minmax(0,1fr);gap:4px 10px}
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


def tradeoff_rows(label: str, cost_heading: str, rows: list[tuple], start: float, most: float | None = None) -> str:
    """
    One row per option: the share found and the share right as two dots on one line, with a cost bar beside them.

    Parameters:
        label, cost_heading: The headings of the names and of the cost bars.
        rows: (name, words under the name, found in %, right in %, cost in dollars). A row with words is highlighted.
        start: Where the axis of the dots starts, in percent. It ends at 100. The cost bars start at 0.
        most: The cost that fills a whole bar, so two charts can share a scale. None: the highest in ``rows``.
    """
    def place(value):
        return 100 * (value - start) / (100 - start)

    most = most or max(row[4] for row in rows)
    html = f"<div class='pair three head'><span>{label}</span><b>Found, and right</b><b>{cost_heading}</b></div>"
    for name, words, found, right, usd in rows:
        # the lower number is written left of its dot and the higher one right of it, so they never cover the line
        found_side, right_side = ("l", "") if found <= right else ("", "l")
        line = f"<i class='range' style='left:{place(min(found, right)):.1f}%;width:{abs(place(right) - place(found)):.1f}%'></i>"
        for value, shown, what, color, side in [(found, f"{found:.0f}%", "found", OTHER_COLOR, found_side),
                                                (right, f"{right:.1f}%", "right", BLUE, right_side)]:
            line += (f"<i class='dot' data-tip='{label} {name}: {value:.1f}% {what}' style='left:{place(value):.1f}%;"
                     f"background:{color}'></i><em class='{side}' style='left:{place(value):.1f}%'>{shown}</em>")
        title = f"<b>{name}<small>{words}</small></b>" if words else name
        fill, ink = (BLUE, WHITE_INK) if words else (PALE, DARK_INK)
        html += (f"<div class='pair three'><span>{title}</span><div class='both'><div class='track{' now' if words else ''}'>{line}"
                 f"</div></div><div class='bar slim'><i data-tip='${usd:,.0f}' style='width:{100 * usd / most:.1f}%;"
                 f"background:{fill};color:{ink}'>${usd:,.0f}</i></div></div>")
    ticks = "".join(f"<s style='left:{at}%'>{start + (100 - start) * at / 100:.0f}%</s>" for at in (0, 50, 100))
    scale = f"<div class='both'><div class='track scale'>{ticks}</div></div>"
    return html + f"<div class='pair three'><span></span>{scale}<span></span></div>"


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


def before_after(before: pd.Series, after: pd.Series, start: float) -> str:
    """
    Two small bars with their 95% ranges, one above the other, for a cell of the table of choices.

    Parameters:
        before, after: Rows with value, lo and hi, in percent.
        start: Where the bars start, in percent. They end at 100.
    """
    def place(percent):
        return 100 * (percent - start) / (100 - start)

    html = ""
    for row, color, range_color in ((before, PALE, BLUE), (after, CHANGED_COLOR, OTHER_COLOR)):
        value, low, high = row["value"], row["lo"], row["hi"]
        html += (f"<div class='mini' data-tip='{value:.1f}% (95% range {low:.1f} to {high:.1f})'><span>{value:.0f}%</span>"
                 f"<div><i style='width:{place(value):.1f}%;background:{color}'></i>"
                 f"<u style='left:{place(low):.1f}%;width:{place(high) - place(low):.1f}%;color:{range_color}'></u></div></div>")
    return html


def mini_axis(start: float) -> str:
    """The scale above a column of ``before_after`` bars."""
    return f"<div class='mini axis'><span></span><div><s>{start:.0f}%</s><s>100%</s></div></div>"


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


def scatter(rules: pd.DataFrame, bands: pd.DataFrame, points: list[tuple], limits: tuple | None = None,
            zone: list[tuple] | None = None) -> str:
    """
    Every option by its recall (across) and precision (up).

    Parameters:
        rules: The best rules without a checker, as a gray line; columns recall and precision. With a "start" column (the
            Jev score each accepts from), each rule also gets a dot.
        bands: The checker at each floor, as a blue line with dots; columns floor, top, recall and precision.
        points: The named dots: (recall, precision, size, color, hover text, words, style), where style is any of
            "ring", "above" and "below".
        limits: Where a small chart's axes run, as (left, right, bottom) in percent; the top is 100. None: a full-size chart
            with room for its words.
        zone: The corners (recall, precision) of the area that meets our bar, shaded green. None: no such area.
    """
    recalls = [*bands["recall"], *(p[0] for p in points)]
    precisions = [*bands["precision"], *(p[1] for p in points)]
    left, right = math.floor(min(recalls) / 5) * 5 - 15, min(100, math.ceil(max(recalls) / 5) * 5 + 5)
    bottom, tick = math.floor(min(precisions) / 5) * 5 - 15, 10
    if limits:
        (left, right, bottom), tick = limits, 5

    def x(value):
        return 100 * (value - left) / (right - left)

    def y(value):
        return 100 * (100 - value) / (100 - bottom)

    def line(table, color):
        path = " ".join(f"{x(r):.2f},{y(p):.2f}" for r, p in zip(table["recall"], table["precision"]))
        return ("<svg viewBox='0 0 100 100' preserveAspectRatio='none'><polyline fill='none' "
                f"stroke='{color}' stroke-width='2' vector-effect='non-scaling-stroke' points='{path}'/></svg>")

    def dot(recall, precision, size, color, tip, words="", style=""):
        fill = f"#fff;border:3px solid {color}" if "ring" in style else color
        place = f"left:{x(recall):.2f}%;top:{y(precision):.2f}%"
        mark = (f"<i data-tip='{tip}' style='{place};width:{size}px;height:{size}px;margin:-{size / 2:g}px;"
                f"background:{fill}'></i>")
        return mark + (f"<span class='{style}' style='{place}'>{words}</span>" if words else "")

    def score(recall, precision, number, color, side=""):
        """The Jev score a dot stands for: below it, or on its "before" or "after" side."""
        return f"<b class='{side}' style='left:{x(recall):.2f}%;top:{y(precision):.2f}%;color:{color}'>{number:g}</b>"

    shaded = ""
    if zone:
        corners = [(min(max(r, left), right), min(max(p, bottom), 100)) for r, p in zone]      # keep it inside the axes
        path = " ".join(f"{x(r):.2f},{y(p):.2f}" for r, p in corners)
        shaded = (f"<svg viewBox='0 0 100 100' preserveAspectRatio='none'><polygon fill='#dff0df' points='{path}'/></svg>"
                  "<em class='bar'>Meets our bar</em>")

    near = rules[(rules["recall"] >= left - 2) & (rules["precision"] >= bottom - 3)]
    up = "".join(f"<u style='top:{y(v):.2f}%'></u><em class='y' style='top:{y(v):.2f}%'>{v}%</em>"
                 for v in np.arange(100, bottom - 1, -tick))
    across = "".join(f"<em class='x' style='left:{x(v):.2f}%'>{v}%</em>" for v in np.arange(left, right + 1, tick))

    def result(r):
        return f"{r.precision:.0f}% right, {r.recall:.0f}% found"

    dots = "".join(dot(r.recall, r.precision, 9, BLUE, f"Checker reads Jev scores {r.floor:g} to {r.top:g}: {result(r)}")
                   for r in bands.itertuples())
    if "start" in rules:
        dots += "".join(dot(r.recall, r.precision, 7, "#999", f"Free: Jev scores of {r.start:g} or more: {result(r)}")
                        for r in near.itertuples())
        # every other rule's Jev score, below its dot
        dots += "".join(score(r.recall, r.precision, r.start, "#666") for r in near.sort_values("start").iloc[::2].itertuples())
    # the highest and lowest score the checker reads from, at the two ends of its line
    for end, side in ((bands["floor"].idxmax(), "before"), (bands["floor"].idxmin(), "after")):
        dots += score(*bands.loc[end, ["recall", "precision", "floor"]], BLUE, side)
    return (f"<p class='ax'>&uarr; Of the matches made, how many are right</p><div class='plot{' small' if limits else ''}'>{shaded}{up}{across}"
            f"{line(near, '#999')}{line(bands, BLUE)}{dots}{''.join(dot(*p) for p in points)}</div>"
            "<p class='ax right'>Of the right matches, how many are found &rarr;</p>")
