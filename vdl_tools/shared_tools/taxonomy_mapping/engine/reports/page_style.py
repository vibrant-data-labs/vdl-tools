"""
The shared look of the report pages
===================================

Page style, charts with hover text, rows that open on click, and small pieces of text used by several reports.
Moved from oneearth/jev/solutions (page_style.py, and the foldable rows of taxonomy_review_report.py).
"""

import re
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


def write_page(html: list[str], title: str, search: str, out_folder: Path, file_name: str, style: str = "",
               scripts: str = "") -> Path:
    """
    Write one self-contained page and return its path.

    Parameters:
        html: The page's parts, in order.
        title: The browser tab's title.
        search: One or two sentences on what the page holds, for search.
        out_folder, file_name: Where the page goes.
        style, scripts: What this page needs besides the shared style and the charts' hover text.
    """
    page = ("<!DOCTYPE html><meta charset='utf-8'><meta name='viewport' content='width=device-width, initial-scale=1'>"
            f"<title>{title}</title><meta name='claude:search' content='{search}'>"
            + PAGE_STYLE + style + "\n".join(html) + TOOLTIP_JS + scripts)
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
# Rows that open on click. Without scripts every row shows open.
# ---------------------------------------------------------------------------

FOLD_STYLE = """<style>
.toc{font-size:13px;color:#555} .toc a{color:#3b6ea5}
.flabels,.fhead{display:grid;gap:12px;align-items:center;padding:5px 4px}
.g-dec{grid-template-columns:14px minmax(280px,3fr) 50px 55px minmax(220px,3fr) minmax(130px,1.2fr)}
.g-kind{grid-template-columns:14px minmax(230px,1.4fr) 50px 55px minmax(300px,5fr)}
.flabels{font-weight:600;font-size:12.5px;color:#555;border-bottom:1.5px solid #ccc}
.fold{border-bottom:1px solid #e3e3e3} .fhead{cursor:pointer;font-size:13px} .fhead:hover{background:#f2f5f9}
.fold .arrow::before{content:'▾';color:#3b6ea5;font-size:15px} .fold.closed .arrow::before{content:'▸'}
.fold.closed>.fbody{display:none} .fbody{padding:2px 0 10px 26px}
.fgroup{font-weight:600;font-size:13px;margin:12px 0 2px;color:#1d2330}
.sev{display:inline-block;background:#c0504d;color:#fff;border-radius:8px;padding:0 6px;font-size:11px;font-weight:600}
table.iss2{border-collapse:collapse;width:100%} table.iss2 td{vertical-align:top;padding:5px 8px;border-bottom:1px solid #eee;font-size:13px}
table.iss2 td.w{width:30%} .fix{color:#2d5f3f} details.wd{margin:2px 0 0} details.wd summary{font-size:12px}
p.cause{margin:10px 0 2px;font-size:13px}</style>"""
FOLD_JS = """<script>
document.querySelectorAll('.fold').forEach(f => f.classList.add('closed'));
document.querySelectorAll('.fold > .fhead').forEach(h => h.addEventListener('click', () => h.parentElement.classList.toggle('closed')));
</script>"""


def fold(grid: str, cells: list[str], body: str) -> str:
    """One row that opens on click to show ``body`` (``FOLD_JS`` closes every row on load)."""
    return (f"<div class='fold'><div class='fhead {grid}'><span class='arrow'></span>"
            + "".join(f"<span>{c}</span>" for c in cells) + f"</div><div class='fbody'>{body}</div></div>")


def fold_labels(grid: str, labels: list[str]) -> str:
    """The column labels above a list of ``fold`` rows with the same ``grid``."""
    return f"<div class='flabels {grid}'><span></span>" + "".join(f"<span>{x}</span>" for x in labels) + "</div>"
