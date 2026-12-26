"""
Progress page: how far a run has got
====================================

One page per mapping run: the eight stages of the process, colored by status, what is still open, the decisions made at
each stage, and links to the run's reports.

It reads two small tables the project keeps by hand, updated when a stage finishes or a decision is made:

- ``stages.csv``     one row per stage (0 to 7): stage, status (done, in progress or to do), the date it last changed, a
                     short summary of what happened, and whats_left (blank when nothing is).
- ``decisions.csv``  one row per decision: stage, date, decided_by, decision (one plain sentence) and recorded_in (where
                     the evidence is written down).

Text in backticks (`like this`) shows as code. The stages are the same for every project, so they are here and not in the
tables. No paid calls. Moved from oneearth/jev/solutions/overview_page.py.
"""

import re
from html import escape
from pathlib import Path

import pandas as pd

from vdl_tools.shared_tools.taxonomy_mapping.engine.settings import MappingSettings

PAGE_FILE = "index.html"
# The page that explains the process, the same for every project; its stage cards are #s0 to #s7
PROCESS_URL = "https://claude.ai/artifact/WqWBnD7zG8Dqn6L8v14W2G"
NEW_TAB = 'target="_blank" rel="noopener"'
STATUS_CLASS = {"done": "done", "in progress": "now", "to do": "todo"}

# One entry per stage, in order: its name, what it decides, and its report's name and number ("" and None: no report).
# Then what its box in the diagram shows: a short name, two lines, and the decision above it ("" for none).
STAGES = [
    ("Review the taxonomy", "Which definitions to fix now, and which questions go to the taxonomy's owner",
     "Taxonomy review", 0, "Review taxonomy", "read definitions,", "fix what is clear", "which fixes"),
    ("Get the text", "The scope, and which organizations need better text before any paid step",
     "Inputs check", 1, "Get the text", "collect each", "organization's work", "what to map"),
    ("Score once", "Nothing: Jev scores every line of work against every entry, once",
     "", None, "Score once", "Jev rates every line", "against every entry", ""),
    ("Label samples", "What counts as a fit, and the samples",
     "", None, "Label samples", "a strong AI gives", "the right answers", "what counts as fit"),
    ("Set the cutoffs", "How strict to be at each level",
     "Tuning", 2, "Set the cutoffs", "keep high, drop low;", "AI checks the middle", "how strict to be"),
    ("Test once", "Whether to use the rule",
     "Mapping quality (the test read)", 3, "Test once", "try the rule once", "on new organizations", "use it or not"),
    ("Full run", "Whether to publish the mapping",
     "Mapping quality (all organizations)", 3, "Full run", "map every", "organization", ""),
    ("Improve", "What to suggest to the taxonomy's owner, and what to change in our process",
     "Improvement suggestions", 4, "Improve", "suggest fixes to the", "taxonomy and text", "what to suggest"),
]
STAGES = pd.DataFrame(STAGES, columns=["name", "decides", "report_name", "report", "short_name", "line1", "line2",
                                       "decision"])

# The report boxes under the stages: number, the stages it hangs from, x, width, name, font size.
# Report 3 is one box, because the test and the full run feed the same report.
REPORT_BOXES = [(0, [0], 14, 134, "Taxonomy review", 12), (1, [1], 174, 134, "Inputs check", 12),
                (2, [4], 654, 134, "Tuning", 12), (3, [5, 6], 808, 306, "Mapping quality", 11),
                (4, [7], 1120, 158, "Improvement suggestions", 11.5)]


def cell(value) -> str:
    """A table cell as HTML: `backticks` show as code, and a blank cell as nothing."""
    return "" if pd.isna(value) else re.sub(r"`([^`]+)`", r"<code>\1</code>", escape(str(value)))


# ---------------------------------------------------------------------------
# The parts of the page
# ---------------------------------------------------------------------------

def arrow_head(name: str, color: str) -> str:
    """An arrow head for the diagram's lines."""
    return (f'<marker id="{name}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
            f'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" style="fill:var({color})"></path></marker>')


def diagram(stages: pd.DataFrame, report_urls: dict[int, str]) -> str:
    """The process page's diagram, each stage colored by its status. Stages link to their cards, reports to their pages."""
    # box fill, outline, outline width and status-text color for each status
    look = {"done": ("--done-soft", "--done", 1.5, "--done"), "in progress": ("--now-soft", "--now", 3, "--now"),
            "to do": ("--surface", "--rule", 1.5, "--muted")}
    mono = "font-family:var(--font-mono)"
    parts = [f'<defs>{arrow_head("ar", "--muted")}{arrow_head("arA", "--accent")}</defs>',
             f'<text x="8" y="12" style="fill:var(--owner);font-size:11.5px;{mono}">DECISIONS</text>']
    for n, stage in STAGES.iterrows():
        x, status = 8 + 160 * n, stages.loc[n, "status"]
        fill, outline, width, status_color = look[status]
        # the decision above the box, joined to it by a dotted line
        if stage["decision"]:
            parts.append(
                f'<rect x="{x + 6}" y="22" width="134" height="26" rx="13" '
                'style="fill:var(--owner-soft);stroke:var(--owner);stroke-width:1"></rect>'
                f'<text x="{x + 73}" y="39" text-anchor="middle" style="fill:var(--owner);font-size:12px;font-weight:600">'
                f'{stage["decision"]}</text><line x1="{x + 73}" y1="48" x2="{x + 73}" y2="70" '
                'style="stroke:var(--owner);stroke-width:1;stroke-dasharray:2 3"></line>')
        # the stage's box
        parts.append(
            f'<a href="#s{n}"><rect x="{x}" y="70" width="146" height="96" rx="8" '
            f'style="fill:var({fill});stroke:var({outline});stroke-width:{width}"></rect>'
            f'<text x="{x + 10}" y="92" style="fill:var(--muted);font-size:12px;{mono}">{n}</text>'
            f'<text x="{x + 26}" y="92" style="fill:var(--ink);font-size:14px;font-weight:600">{stage["short_name"]}</text>'
            f'<text x="{x + 10}" y="114" style="fill:var(--ink-2);font-size:12px">{escape(stage["line1"])}</text>'
            f'<text x="{x + 10}" y="130" style="fill:var(--ink-2);font-size:12px">{escape(stage["line2"])}</text>'
            f'<text x="{x + 10}" y="156" style="fill:var({status_color});font-size:11.5px;{mono};font-weight:500">'
            f'{status}</text></a>')
        if n < len(STAGES) - 1:          # an arrow to the next stage
            parts.append(f'<line x1="{x + 148}" y1="118" x2="{x + 157}" y2="118" '
                         'style="stroke:var(--muted);stroke-width:1.5" marker-end="url(#ar)"></line>')

    for report, under, x, width, name, size in REPORT_BOXES:
        url = report_urls.get(report)
        fill, color = ("--accent-soft", "--accent") if url else ("--todo-soft", "--muted")
        middle = x + width / 2
        box = (f'<rect x="{x}" y="192" width="{width}" height="40" rx="5" '
               f'style="fill:var({fill});stroke:var({color});stroke-width:1"></rect>'
               f'<text x="{middle}" y="207" text-anchor="middle" '
               f'style="fill:var({color});font-size:10.5px;{mono};letter-spacing:0.06em">REPORT {report}</text>'
               f'<text x="{middle}" y="224" text-anchor="middle" '
               f'style="fill:var({color});font-size:{size}px;font-weight:600">{name}</text>')
        parts.append(f'<a href="{url}" {NEW_TAB}>{box}</a>' if url else box)
        for n in under:
            line_x = 8 + 160 * n + 73
            parts.append(f'<line x1="{line_x}" y1="166" x2="{line_x}" y2="192" style="stroke:var({color});stroke-width:1"></line>')

    # the way back: from Report 4 to scoring and labelling, joined by a failed test
    dashed = 'style="fill:none;stroke:var(--accent);stroke-width:1.5;stroke-dasharray:5 4"'
    parts.append(f'<path d="M1199,232 V268 H401 V170" {dashed} marker-end="url(#arA)"></path>'
                 f'<path d="M561,268 V170" {dashed} marker-end="url(#arA)"></path>'
                 f'<path d="M881,232 V268" {dashed}></path>'
                 '<text x="887" y="254" style="fill:var(--accent);font-size:11px;font-weight:600">if it fails</text>'
                 '<text x="800" y="288" text-anchor="middle" style="fill:var(--accent);font-size:12.5px">after a change: '
                 'score, label or check again as needed, then test on new organizations</text>')
    legend = "".join(f'<span style="--c:var({color})">{name}</span>' for name, color in
                     [("Done", "--done"), ("In progress", "--now"), ("To do", "--todo"), ("Report", "--accent"),
                      ("Decisions", "--owner")])
    return ('<figure><div class="svgbox"><svg id="fig-process" viewBox="0 0 1280 300" role="img" aria-label="The eight '
            'stages of the mapping, coloured by status in this run, with the decisions above and the five reports below, '
            f'each linked.">{"".join(parts)}</svg></div><div class="legend">{legend}</div></figure>')


def where_we_are(stages: pd.DataFrame) -> str:
    """The first stage that isn't done, and everything still open in any stage."""
    unfinished = stages[stages["status"] != "done"]
    current = "Every stage is done."
    if len(unfinished):
        n = unfinished.index[0]
        current = (f'Current stage: <a href="#s{n}"><b>{n}. {STAGES.loc[n, "name"]}</b></a> '
                   f'({unfinished["status"].iloc[0]}).')
    still_open = "".join(f'<li><a href="#s{n}">Stage {n}</a>: {cell(left)}</li>'
                         for n, left in stages["whats_left"].dropna().items())
    still_open = f"<h3>Still open</h3><ul>{still_open}</ul>" if still_open else ""
    return f'<div class="callout"><p>{current}</p>{still_open}</div>'


def stage_card(n: int, row: pd.Series, decisions: pd.DataFrame, page: dict) -> str:
    """One stage: its status, what happened, the decisions made, what is still open, and its report."""
    stage, status_class = STAGES.loc[n], STATUS_CLASS[row["status"]]
    links = ""
    if stage["report_name"]:
        label, url = f"<b>Report {stage['report']:.0f}:</b>", page.get("report_urls", {}).get(stage["report"])
        links = (f'<a class="tag report" href="{url}" {NEW_TAB}>{label} {stage["report_name"]}</a>' if url
                 else f'<span class="tag report missing">{label} not published yet</span>')
    links += "".join(f' <a class="tag report" href="{url}" {NEW_TAB}><b>{label}</b></a>'
                     for label, url in page.get("extra_links", {}).get(n, []))

    rows = decisions[decisions["stage"] == n].sort_values("date")
    table = '<p class="small">No decisions recorded for this stage.</p>'
    if len(rows):
        body = "".join(f'<tr><td class="d">{cell(d.date)}</td><td>{cell(d.decision)}</td><td class="who">'
                       f'{cell(d.decided_by)}</td><td class="src">{cell(d.recorded_in)}</td></tr>' for d in rows.itertuples())
        table = ('<div class="tbl"><table><thead><tr><th>Date</th><th>Decision</th><th>By</th><th>Recorded in</th></tr>'
                 f'</thead><tbody>{body}</tbody></table></div>')
    date = f'<span class="date">{cell(row["date"])}</span>' if pd.notna(row["date"]) else ""
    left = f'<p class="left"><b>Still open:</b> {cell(row["whats_left"])}</p>' if pd.notna(row["whats_left"]) else ""
    return f"""
    <article class="stage {status_class}" id="s{n}">
      <div class="stage-meta">
        <h3><span class="stage-n">{n}</span>{stage["name"]}</h3>
        <span class="pill {status_class}">{row["status"]}</span>{date}
        {links}
        <a class="how" href="{PROCESS_URL}#s{n}" {NEW_TAB}>How this stage works</a>
      </div>
      <p class="decides"><b>Decides:</b> {stage["decides"]}</p>
      <p>{cell(row["summary"])}</p>
      {table}
      {left}
    </article>"""


CSS = """
/* Layout: full-width text; the process diagram coloured by status, what is open, then one card per stage. */
:root {
  --bg: #f4f6f9; --surface: #ffffff; --ink: #17202b; --ink-2: #485564; --muted: #6f7c89; --rule: #dbe1e8;
  --accent: #2552a8; --accent-soft: #e3eaf7; --owner: #8b44b8; --owner-soft: #f2e8f8;
  --done: #2a8a5b; --done-soft: #e2f2e9; --now: #b07608; --now-soft: #fbf0d9; --todo: #8d99a6; --todo-soft: #eceff3;
  --font-head: "IBM Plex Sans Condensed", "Arial Narrow", Arial, sans-serif;
  --font-body: "IBM Plex Sans", system-ui, -apple-system, "Segoe UI", sans-serif;
  --font-mono: "IBM Plex Mono", ui-monospace, Menlo, Consolas, monospace;
}
@media (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) {
    --bg: #11161d; --surface: #19212b; --ink: #e6ebf1; --ink-2: #b2bdc9; --muted: #8592a0; --rule: #2b3643;
    --accent: #7ea6f0; --accent-soft: #1d2b45; --owner: #c58be6; --owner-soft: #2c1f37;
    --done: #4cc08a; --done-soft: #17332a; --now: #e7b04a; --now-soft: #3a2f17; --todo: #7d8a97; --todo-soft: #222b35;
    color-scheme: dark;
  }
}
:root[data-theme="dark"] {
  --bg: #11161d; --surface: #19212b; --ink: #e6ebf1; --ink-2: #b2bdc9; --muted: #8592a0; --rule: #2b3643;
  --accent: #7ea6f0; --accent-soft: #1d2b45; --owner: #c58be6; --owner-soft: #2c1f37;
  --done: #4cc08a; --done-soft: #17332a; --now: #e7b04a; --now-soft: #3a2f17; --todo: #7d8a97; --todo-soft: #222b35;
  color-scheme: dark;
}
* { box-sizing: border-box; }
body { background: var(--bg); color: var(--ink); font-family: var(--font-body); font-size: 15px; line-height: 1.5;
  padding-left: max(16px, env(safe-area-inset-left, 0px)); padding-right: max(16px, env(safe-area-inset-right, 0px));
  padding-block: 28px 64px; }
.wrap { max-width: 1440px; margin: 0 auto; display: flex; flex-direction: column; gap: 28px; }
h1, h2, h3 { font-family: var(--font-head); margin: 0; line-height: 1.2; text-wrap: balance; }
h1 { font-size: 28px; font-weight: 600; } h2 { font-size: 20px; font-weight: 600; } h3 { font-size: 16px; font-weight: 600; }
p { margin: 0; } a { color: var(--accent); } a:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
ul { margin: 0; padding-left: 20px; display: flex; flex-direction: column; gap: 4px; }
code { font-family: var(--font-mono); font-size: 0.88em; background: var(--todo-soft); padding: 1px 5px; border-radius: 4px; }
section { display: flex; flex-direction: column; gap: 14px; }
.eyebrow { font-family: var(--font-mono); font-size: 11.5px; letter-spacing: 0.08em; text-transform: uppercase; color: var(--accent); }
.lede { font-size: 16px; color: var(--ink-2); }
.small { font-size: 13.5px; color: var(--ink-2); }

/* The diagram: the process page's, coloured by status; scrolls sideways on narrow screens. */
figure { margin: 0; background: var(--surface); border: 1px solid var(--rule); border-radius: 8px; padding: 16px; display: flex; flex-direction: column; gap: 10px; min-width: 0; }
.svgbox { overflow-x: auto; }
.svgbox svg { display: block; width: 100%; height: auto; }
#fig-process { min-width: 1120px; }
svg text { font-family: var(--font-body); }
#fig-process a { cursor: pointer; }
#fig-process a:hover rect { stroke-width: 2.5; }
.legend { display: flex; flex-wrap: wrap; gap: 6px 18px; font-size: 13px; color: var(--ink-2); }
.legend span::before { content: ""; display: inline-block; width: 10px; height: 10px; border-radius: 2px; margin-right: 6px; vertical-align: -1px; background: var(--c); }

.callout { background: var(--accent-soft); border-radius: 8px; padding: 12px 16px; display: flex; flex-direction: column; gap: 8px; }
.callout h3 { font-size: 14.5px; }

/* Stage cards */
.stages { display: flex; flex-direction: column; gap: 12px; }
.stage { background: var(--surface); border: 1px solid var(--rule); border-left: 4px solid var(--todo); border-radius: 8px;
  padding: 14px 16px; display: flex; flex-direction: column; gap: 10px; scroll-margin-top: 16px; min-width: 0; }
.stage.done { border-left-color: var(--done); } .stage.now { border-left-color: var(--now); }
.stage:target { outline: 2px solid var(--accent); outline-offset: 2px; }
.stage-meta { display: flex; flex-wrap: wrap; gap: 6px 10px; align-items: center; }
.stage-meta h3 { display: flex; gap: 8px; align-items: baseline; margin-right: 4px; }
.stage-n { font-family: var(--font-mono); font-size: 13px; color: var(--muted); font-weight: 500; }
.pill { font-family: var(--font-mono); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em; padding: 2px 8px; border-radius: 10px; }
.pill.done { background: var(--done-soft); color: var(--done); } .pill.now { background: var(--now-soft); color: var(--now); }
.pill.todo { background: var(--todo-soft); color: var(--muted); }
.date { font-family: var(--font-mono); font-size: 12.5px; color: var(--muted); }
.tag { font-size: 13px; border-radius: 6px; padding: 3px 9px; background: var(--accent-soft); color: inherit; text-decoration: none; }
.tag b { color: var(--accent); font-weight: 600; }
a.tag:hover b { text-decoration: underline; }
.tag.missing { background: var(--todo-soft); } .tag.missing b { color: var(--muted); }
.how { font-size: 13px; margin-left: auto; }
.decides { font-size: 13.5px; color: var(--ink-2); } .decides b { color: var(--owner); }
.left { font-size: 14px; background: var(--now-soft); border-radius: 6px; padding: 6px 10px; }

.tbl { overflow-x: auto; border: 1px solid var(--rule); border-radius: 6px; }
table { border-collapse: collapse; width: 100%; font-size: 13.5px; }
th, td { text-align: left; padding: 6px 10px; border-bottom: 1px solid var(--rule); vertical-align: top; }
th { font-family: var(--font-mono); font-size: 11px; letter-spacing: 0.04em; text-transform: uppercase; color: var(--muted); font-weight: 500; }
tr:last-child td { border-bottom: 0; }
td.d { font-family: var(--font-mono); font-variant-numeric: tabular-nums; white-space: nowrap; color: var(--ink-2); }
td.who { white-space: nowrap; }
td.src { color: var(--ink-2); font-size: 12.5px; }
td.src code { white-space: nowrap; }
footer { font-size: 12.5px; color: var(--muted); border-top: 1px solid var(--rule); padding-top: 14px; display: flex; flex-direction: column; gap: 4px; }
"""


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------

def build_page(tables_folder: Path, out_folder: Path, settings: MappingSettings, page: dict) -> Path:
    """
    Write the progress page of one run.

    Parameters:
        tables_folder: The folder with stages.csv and decisions.csv.
        out_folder: Where the page goes.
        settings: The taxonomy's settings.
        page: The project's own words for this run: "run_date"; "note", the opening sentence; "footer", a list of lines
            (HTML) on where the page's facts are kept; and, optional, "report_urls", report number -> the page's address,
            and "extra_links", stage number -> list of (label, address).

    Returns:
        The page's path.
    """
    stages = pd.read_csv(Path(tables_folder) / "stages.csv").set_index("stage").sort_index()
    decisions = pd.read_csv(Path(tables_folder) / "decisions.csv")
    # typos in tables kept by hand
    unknown = set(stages["status"]) - set(STATUS_CLASS)
    if unknown:
        raise ValueError(f"Unknown status in stages.csv: {unknown}. Use one of {list(STATUS_CLASS)}.")
    if stages.index.tolist() != STAGES.index.tolist():
        raise ValueError("stages.csv needs exactly one row for each stage 0 to 7.")
    unknown = set(decisions["stage"]) - set(STAGES.index)
    if unknown:
        raise ValueError(f"Unknown stage in decisions.csv: {unknown}. Use 0 to 7.")

    n_done = (stages["status"] == "done").sum()
    title = f"{settings.project} Mapping Progress"
    cards = "".join(stage_card(n, row, decisions, page) for n, row in stages.iterrows())
    footer = "".join(f"\n  <span>{line}</span>" for line in page["footer"])
    html = f"""<!DOCTYPE html>
<meta charset="utf-8">
<title>{title}</title>
<meta name="claude:search" content="Progress page for the {settings.taxonomy_name} mapping: the eight stages coloured by status, what is still open, the decisions made at each stage, and links to the run's reports. A project tracker and decision log.">
<meta name="viewport" content="width=device-width,initial-scale=1">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@400;500;600&family=IBM+Plex+Sans+Condensed:wght@500;600&family=IBM+Plex+Mono:wght@400;500&display=swap">
<style>{CSS}</style>
<div class="wrap">
<header style="display:flex;flex-direction:column;gap:10px">
  <div class="eyebrow">VDL · taxonomy mapping · {settings.project} · run of {page["run_date"]}</div>
  <h1>{title}</h1>
  <p class="lede">{escape(page["note"])} {n_done} of 8 stages done. Each stage below shows what was decided, by whom, where it is recorded, and the report behind it. How each stage works is on the general <a href="{PROCESS_URL}" {NEW_TAB}>Taxonomy Mapping Process</a> page.</p>
</header>
<section>
  {diagram(stages, page.get("report_urls", {}))}
</section>
<section>
  <h2>Where we are</h2>
  {where_we_are(stages)}
</section>
<section>
  <h2>The eight stages</h2>
  <div class="stages">{cards}</div>
</section>
<footer>{footer}
</footer>
</div>
"""
    out_file = Path(out_folder) / PAGE_FILE
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(html, encoding="utf-8")
    print(f"Wrote {out_file} ({n_done} of {len(STAGES)} stages done, {len(decisions)} decisions)")
    return out_file
