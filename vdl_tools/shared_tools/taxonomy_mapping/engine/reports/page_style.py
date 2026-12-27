"""
The shared look of the report pages
===================================

Page style, charts with hover text, the large numbers and bars at the top of a report, and small pieces of text used by
several reports.
"""

import re
from datetime import date
from pathlib import Path

import altair as alt
import pandas as pd
import vl_convert as vlc

PAGE_STYLE = """<style>
body{font:14px/1.45 Inter,system-ui,sans-serif;margin:24px;color:#1d2330;background:#fff}
h1{font-size:22px} h2{font-size:17px;margin-top:28px} h3{font-size:14px}
.sub,.note{color:#555} table.t{border-collapse:collapse;margin:8px 0 16px}
.more{border-top:1px solid #ddd;margin:0;overflow-x:auto} .more>summary{padding:11px 2px;font-weight:600}
details{margin:4px 0 14px} .terms{background:#f2f5f9;border-radius:6px;padding:10px 14px;font-size:13px;line-height:1.55} summary{cursor:pointer;color:#3b6ea5}
table.t th,table.t td{padding:3px 8px;border-bottom:1px solid #e3e3e3;text-align:left;font-size:13px}
svg{max-width:100%;height:auto}
#tip{position:fixed;pointer-events:none;background:#1d2330;color:#fff;font-size:12px;padding:4px 8px;
     border-radius:4px;max-width:420px;display:none;z-index:10}
@media (max-width:600px){body{margin:16px}}</style>"""

# The box at the top of a page whose numbers are not final
NOTICE_STYLE = ("<style>.notice{background:#fff4e5;border-left:4px solid #e0a040;padding:10px 14px;margin:12px 0;"
                "font-size:13px;line-height:1.55}</style>")


# ---------------------------------------------------------------------------
# Text
# ---------------------------------------------------------------------------

# what every report means by a text
TEXT_MEANING = ("<b>Text:</b> a line of work (one kind of work an organization does, extracted by an AI model from its "
                "website or description) or an organization's short description. ")


def day(iso_date: str) -> str:
    """'2026-12-16' as '16 December 2026'."""
    d = date.fromisoformat(iso_date)
    return f"{d.day} {d:%B %Y}"


def month(iso_date: str) -> str:
    """'2026-12-16' as 'December'."""
    return f"{date.fromisoformat(iso_date):%B}"


def percent(value: float) -> str:
    """A whole percentage; a dash when there was nothing to measure."""
    return "–" if pd.isna(value) else f"{value:.0f}%"


def written_by(script: str) -> str:
    """The last line of a report."""
    return (f"<p class='sub' style='margin-top:28px'>Written by <code>{script}</code> (vdl-tools) from stored results; "
            "no new AI calls.</p>")


def back_link(url: str | None) -> str:
    """The first line of a report: a link to the run's progress page (nothing without its address)."""
    if not url:
        return ""
    return f"<p class='sub'><a href='{url}' target='_blank' rel='noopener'>&larr; Back to the progress page</a></p>"


def bullets(items: list[str]) -> str:
    """A bullet list."""
    return "<ul>" + "".join(f"<li>{x}</li>" for x in items) + "</ul>"


def html_table(df: pd.DataFrame) -> str:
    """A table as the pages show it; missing values are blank."""
    return df.to_html(index=False, border=0, classes="t", na_rep="")


def more(title: str, html: list[str]) -> str:
    """A section of detail that opens on click."""
    return f"<details class='more'><summary>{title}</summary>{''.join(html)}</details>"


def model_name(model: str, effort: str = "") -> str:
    """A model id in plain words: "anthropic/claude-sonnet-5.5" -> "Claude Sonnet 5.5"."""
    name = " ".join(w.capitalize() for w in model.split("/")[-1].split("-"))
    return f"{name} at effort {effort}" if effort else name


def write_page(html: list[str], title: str, search: str, out_folder: Path, file_name: str,
               style: str = "") -> Path:
    """
    Write one self-contained page and return its path.

    Parameters:
        html: The page's parts, in order.
        title: The browser tab's title.
        search: One or two sentences on what the page holds, for search.
        out_folder, file_name: Where the page goes.
        style: What this page needs besides the shared style.
    """
    page = ("<!DOCTYPE html><meta charset='utf-8'><meta name='viewport' content='width=device-width, initial-scale=1'>"
            f"<title>{title}</title><meta name='claude:search' content='{search}'>"
            + PAGE_STYLE + style + "\n".join(html) + TOOLTIP_JS)
    out_file = Path(out_folder) / file_name
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(page, encoding="utf-8")
    print(f"Wrote {out_file}")
    return out_file


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

def svg(chart: alt.TopLevelMixin) -> str:
    """The chart as static SVG. A mark encoded with ``description`` shows that text on hover.

    Vega writes each mark's description into an ``aria-label``; browsers show a tooltip only for an
    SVG ``<title>`` child, so each such label is copied into one. No script needed.
    """
    out = vlc.vegalite_to_svg(chart.to_dict())
    # only self-closing mark shapes (bars, dots, rules); axes and legends are <g> groups and are skipped
    return re.sub(r'<(path|line|circle|rect)\b([^>]*?)aria-label="([^"]*)"([^>]*?)/>',
                  r'<\1\2aria-label="\3"\4><title>\3</title></\1>', out)


TOOLTIP_JS = """<div id='tip'></div><script>
const tip = document.getElementById('tip');
document.querySelectorAll('svg title').forEach(t => {
  t.parentElement.dataset.tip = t.textContent;
  t.remove();                                   // avoid a second, native tooltip
});
document.querySelectorAll('[data-tip]').forEach(mark => {
  mark.addEventListener('mousemove', e => {
    tip.textContent = mark.dataset.tip; tip.style.display = 'block';
    tip.style.left = Math.max(4, Math.min(e.clientX + 12, innerWidth - 430)) + 'px'; tip.style.top = (e.clientY + 14) + 'px';
  });
  mark.addEventListener('mouseleave', () => { tip.style.display = 'none'; });
});
// Clickable legends: where a chart's marks have hover text starting with a legend name (the Sector
// scatterplot), clicking that name fades every other name's marks. Click it again, or the chart, to clear.
document.querySelectorAll('svg').forEach(svg => {
  const marks = [...svg.querySelectorAll('[data-tip]')];
  const labels = [...svg.querySelectorAll('.role-legend-label text')];
  const pick = name => {
    svg.dataset.picked = name;
    marks.forEach(m => { m.style.opacity = !name || m.dataset.tip.startsWith(name + ':') ? '' : '0.1'; });
    labels.forEach(t => { t.style.opacity = !name || t.textContent === name ? '' : '0.35'; });
  };
  labels.forEach(label => {
    const name = label.textContent;
    const entry = label.parentElement.parentElement;        // one legend entry: its dot and its name
    if (!marks.some(m => m.dataset.tip.startsWith(name + ':'))) return;
    entry.style.cursor = 'pointer';
    entry.querySelectorAll('[pointer-events]').forEach(g => g.setAttribute('pointer-events', 'all'));
    entry.addEventListener('click', e => { e.stopPropagation(); pick(svg.dataset.picked === name ? '' : name); });
  });
  svg.addEventListener('click', () => pick(''));
});</script>"""


# ---------------------------------------------------------------------------
# The top of a report: large numbers, and one row of bars per finding
# ---------------------------------------------------------------------------

BLUE, PALE, GREY = "#2a78d6", "#c9dff7", "#e4e4e1"
WHITE_INK, DARK_INK = "#fff", "#1d2330"
METHOD_OWNER = "VDL"         # who receives the suggestions about the texts, the extraction and our method

HEADLINE_STYLE = """<style>
:root{color-scheme:light}*{box-sizing:border-box;min-width:0}
body{font-size:15px;line-height:1.5;margin:0;padding:20px max(16px,2.5vw) 40px}
h1{font-size:24px;line-height:1.25;margin:4px 0}h2{font-size:18px;margin:34px 0 2px}h3{margin:12px 0 4px}p{margin:4px 0 10px}
.tiles{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:18px 0}
.tiles div{background:#eef4fb;border-radius:8px;padding:14px 16px}.tiles b,.tiles span,.tiles small{display:block}
.tiles b{font-size:38px;line-height:1.1;color:#1c5cab}.tiles small{font-size:13px;color:#555;margin-top:6px}
.two{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px 44px}
.row{display:grid;grid-template-columns:100px minmax(0,1fr) 116px;gap:14px;align-items:center;margin:8px 0}
.row.wide{grid-template-columns:150px minmax(0,1fr)}.row.why{grid-template-columns:minmax(0,5fr) minmax(0,6fr);margin:12px 0}
.row small{display:block;color:#555;font-size:13px}.row small.lower{color:#b3261e;font-weight:600}
.track{position:relative;height:32px;margin:0 8px;border-bottom:1px solid #e3e3e3}.track i,.track s{position:absolute}
.range{height:3px;top:20px;opacity:.6;border-radius:2px}.dot{width:10px;height:10px;top:16px;margin-left:-5px;border-radius:50%}
.range.old{top:7px}.dot.old{top:3px;background:#fff;border:2.5px solid #777}
.axis{margin:0}.axis .track{border:0;height:16px}.axis s{transform:translateX(-50%);text-decoration:none;color:#666;font-size:12px}
.bar{display:flex;gap:2px;height:30px}
.bar i{font-style:normal;font-size:13px;display:flex;align-items:center;justify-content:center;overflow:hidden;border-radius:2px}
.key{display:flex;flex-wrap:wrap;gap:4px 18px;font-size:13px;color:#444}
.key i{display:inline-block;width:12px;height:12px;border-radius:2px;margin-right:6px;vertical-align:-1px}
.key i.round{border-radius:50%}.key i.ring{border:3px solid #777;border-radius:50%}
@media(max-width:760px){.tiles{grid-template-columns:repeat(2,minmax(0,1fr))}.two,.row.why{grid-template-columns:minmax(0,1fr)}
.row.why{gap:4px}.row{grid-template-columns:76px minmax(0,1fr) 100px;gap:8px}.row.wide{grid-template-columns:90px minmax(0,1fr)}
.tiles b{font-size:30px}}
</style>"""
# five large numbers in one row; on a phone the fifth takes a full row
FIVE_TILES_STYLE = ("<style>@media(min-width:761px){.tiles{grid-template-columns:repeat(5,minmax(0,1fr))}}"
                    "@media(max-width:760px){.tiles div:last-child{grid-column:1/-1}}</style>")


def key(items: list[tuple[str, str, str]]) -> str:
    """The line that explains colors: (name, color, "round", "ring" or "" for a square); no color for plain words."""
    html = ""
    for name, color, shape in items:
        mark = f"<i class='{shape}' style='background:{color}'></i>" if color else ""
        html += f"<span>{mark}{name}</span>"
    return f"<p class='key'>{html}</p>"


def tiles(numbers: list[tuple[str, str, str]]) -> str:
    """The large numbers: (number, what it counts, the smaller line below)."""
    return "<div class='tiles'>" + "".join(
        f"<div><b>{number}</b><span>{words}</span><small>{below}</small></div>" for number, words, below in numbers) + "</div>"


def stacked_bar(parts: list[tuple[str, float, str, str, str]]) -> str:
    """One bar: (hover text, width in percent, words on it, color, ink) for each part."""
    return "<div class='bar'>" + "".join(
        f"<i data-tip='{tip}' style='width:{width:.2f}%;background:{color};color:{ink}'>{words}</i>"
        for tip, width, words, color, ink in parts if width > 0) + "</div>"


def bar_row(name: str, below: str, parts: list[tuple[str, float, str, str, str]]) -> str:
    """One finding: its name and a smaller line on the left, its bar on the right (parts: see stacked_bar)."""
    return f"<div class='row why'><span><b>{name}</b><small>{below}</small></span>{stacked_bar(parts)}</div>"
