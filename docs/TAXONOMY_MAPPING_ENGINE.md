# Taxonomy mapping engine: the steps of one run

A plan, not yet code (draft, 2026-12-21). It shows how one shared Jev + checker engine in
vdl-tools would run a taxonomy mapping for any project (Drawdown, One Earth, Climate
Landscape, a new taxonomy), and how the three Linear plans for it fit into one project.

The method itself is the one proven on Drawdown (14 Dec 2026 run) and One Earth (16 Dec 2026
run). Its full description is the `taxonomy-mapping-jev` skill
(`drawdown/.claude/skills/taxonomy-mapping-jev/`, to move here). This page only shows the order
of the steps and what each run kind skips.

## Three kinds of run

Every run starts from new data (new organizations, new website text) or from what the last run
found. The project lead picks one of three kinds:

| Run kind | When | What it skips | Paid steps |
| -- | -- | -- | -- |
| **Update** | Minor refresh: new organizations or text, same taxonomy, same adopted method | All of tuning | Only for organizations and texts not seen before (the cache covers the rest) |
| **Improve and re-tune** | The last run's Report 4 points to fixes worth making: a taxonomy revision, new Jev questions, a new labeller or checker | Nothing, but it reuses what has not changed: scores of unchanged entries, labels of untouched pairs | Re-scoring changed entries, labelling only what is new or touched, a fresh test sample |
| **First run of a new taxonomy** | No method exists yet | Nothing; there are no earlier labels to reuse | Full labelling and tuning |

"Improve" and "first run" are the same tuning steps. A first run is an improve with nothing
to carry forward.

**Every run ends with the same assessment**: Report 3 (mapping quality) with the standard
comparison against the previous run and the live dashboard, then Report 4 (improvement
suggestions), which feeds the next run.

## The steps

Orange boxes make paid calls; each one prints a quote and stops above an approved cap. Blue
boxes are free (no calls). Diamonds are the project lead's decisions. Green boxes are the
reports.

```mermaid
flowchart TD
    start(["New organizations or text,<br/>or findings from the last run"])
    inputs["<b>Inputs</b><br/>activity extraction v2 and descriptions<br/>(cached: only new texts cost)"]
    r1[["Report 1: inputs check"]]
    kind{"Which kind of run?"}

    start --> inputs --> r1 --> kind

    subgraph TUNE["TUNE: set or improve the method (skipped in an update)"]
        direction TB
        prev["Read the last run's Report 4<br/>and the findings log"]
        change{"Change the<br/>taxonomy?"}
        review["<b>Taxonomy review</b><br/>new version of the taxonomy,<br/>with a crosswalk from the old one"]
        r0[["Report 0: taxonomy review"]]
        score["<b>Score</b><br/>Jev on every text;<br/>only changed entries re-scored"]
        label["<b>Label the samples</b> (Opus)<br/>carry forward earlier labels where nothing changed;<br/>label only new or touched pairs"]
        rule["<b>Choose the rule</b><br/>rule search on stored scores,<br/>checker band"]
        r2[["Report 2: tuning"]]
        test["<b>Test once</b><br/>on a fresh final sample"]
        adopt{"Adopt the<br/>new method?"}
        pin["Method pinned in the taxonomy's settings:<br/>taxonomy version, questions, band, checker version"]

        prev --> change
        change -->|yes| review
        change -->|"no: new questions,<br/>labeller or checker"| score
        review --> r0 --> score
        score --> label --> rule --> r2 --> test --> adopt
        adopt -->|yes| pin
        adopt -->|"no: keep the method in use"| keep["Keep the earlier method"]
    end

    kind -->|"Improve and re-tune"| prev
    kind -->|"First run of a new taxonomy"| review

    subgraph MAP["MAP: apply the adopted method (every run)"]
        direction TB
        step1["<b>Jev full pass</b><br/>every text against every entry,<br/>down to the full-pass depth"]
        checker["<b>Band checker</b> (Sonnet)<br/>only pairs inside the adopted band"]
        deep{"Deeper levels left?<br/>(set per taxonomy)"}
        step2["<b>Jev deep pass</b><br/>deeper entries only under candidate parents:<br/>matched, or widened to recover missed parents"]
        export["<b>Export</b><br/>roll-up to the organization,<br/>stopped lines moved down, funding split"]
        record["Run record: taxonomy version, method version,<br/>labels used, the previous run"]

        step1 --> checker --> deep
        deep -->|yes| step2 --> export
        deep -->|"no: the full pass<br/>reached the target level"| export
        export --> record
    end

    kind -->|"Update"| step1
    pin --> step1
    keep --> step1

    subgraph ASSESS["ASSESS: every run"]
        direction TB
        r3[["Report 3: mapping quality<br/>with the standard comparison:<br/>live dashboard, previous run, this run"]]
        dash["<b>Dashboard check</b><br/>staging against live, any dimension"]
        r4[["Report 4: improvement suggestions"]]
        publish{"Publish to<br/>the dashboard?"}

        r3 --> dash --> r4 --> publish
    end

    record --> r3
    publish -->|yes| live(["Dashboard updated"])
    r4 -. "findings feed<br/>the next run" .-> start

    classDef paid fill:#fde2c8,stroke:#c8641e,color:#3a2008
    classDef free fill:#dbe9f7,stroke:#3a6ea5,color:#0e2a47
    classDef report fill:#d9f0dc,stroke:#2e7d3a,color:#0f3316
    classDef decide fill:#fff6c9,stroke:#a08400,color:#3a3000
    classDef endpoint fill:#eeeeee,stroke:#777777,color:#222222

    class inputs,score,label,test,step1,checker,step2 paid
    class prev,review,rule,pin,keep,export,record,dash free
    class r0,r1,r2,r3,r4 report
    class kind,change,adopt,publish,deep decide
    class start,live endpoint
```

Notes on the diagram:

- **Taxonomy review needs no text.** It can run before Inputs, for example on a client's
  taxonomy before anyone decides to map onto it. Its reading of the definitions against each
  other is an LLM or human step.
- **Full pass and deep pass.** The deep pass is a cost saving, not a fixed step. Each taxonomy
  sets a full-pass depth: the levels where every text is scored against every entry. By
  default that is every level down to the target level, and there is no deep pass. A taxonomy
  with only three levels (levels 0 to 2) never needs one. A deep pass is worth it only when a
  deeper level has so many entries that scoring every pair costs too much. One Earth's
  Sub-Terms and Drawdown's Activities were the cases so far. Which parents a deep pass scores
  under is also a setting. "Matched parents only" is the cheapest. A wider set (parents just
  below the band, or every parent) costs more, but a deep match then brings back a parent that
  Jev or the checker missed, which can raise the parents' recall. When the deep level is the
  target level, the band and the checker also have to cover that level. Which strategy is
  worth it is an open question (see the gaps below).
- **Choose the rule** is free on stored scores, but trying the checker on every pair the
  labeller read is a small paid step.
- **Children in a parent's question is an explicit choice in every run** (VIB-305). Each
  level's children can be left out of the parent's question, listed as examples that widen
  it, or listed as the complete list that limits it. Jev, the labeller and the checker must
  all use the same choice. It is a setting, the run record stores it, and an improve run
  asks it again instead of inheriting it silently. Drawdown has so far left its Activities
  out of the Solution questions. Its one test (2026-11-16) showed them only to Jev, with no
  gain, so its next improve run re-tests them like with like.
- **Assess in an update run.** The method has not changed, so the test-sample precision and
  recall are the same as the last tuned run. What can change is coverage, depth and funding on
  all organizations, which the standard comparison shows. Whether an update run should also
  label a small spot-check of the new organizations is an open decision (see below).

## Where each step's code comes from

| Block | Step | Code today | Planned issue |
| -- | -- | -- | -- |
| Map | Inputs, taxonomy loading, Jev full pass and deep pass | `oe_jev.py`, `jev_drawdown.py`, `build_inputs.py`, `score_step1.py`, `score_step2.py` | VIB-291 |
| Map | When to use a deep pass, and under which parents | `score_step2.py` (matched parents only) | VIB-303 |
| Map | Band checker, match rule, roll-up, export | `band_checker.py`, `export_full.py` | VIB-292 |
| Map | One entry point for a pipeline | none yet | VIB-296 |
| All | Quote-and-cap guard on every paid step | repeated in every paid script | VIB-295 |
| Tune | Samples, labellers, rule search | `core_labeller.py`, `sub_term_labeller.py` / `activity_labeller.py`, `rule_search.py` | VIB-293 |
| Tune | Taxonomy review | `taxonomy_review_inputs.py`, `_findings.py`, `_report.py` | VIB-203 |
| Tune | Carry forward earlier labels | none yet (method Part C, untested) | VIB-302 |
| Tune | Children in a parent's question, as a setting | per project today (`oe_jev.EXAMPLES_SENTENCE`; Drawdown `activity_examples_test.py`) | VIB-305 |
| Assess | Reports 1, 3 and 4, progress page, page style | `inputs_report.py`, `quality_report.py`, `improvement_report.py`, `overview_page.py`, `page_style.py` | VIB-294 |
| Tune | Reports 0 and 2 | `taxonomy_review_report.py`, `tuning_report.py` | VIB-307 |
| Assess | Standard comparison and dashboard check | Report 3 dashboard sections; `drawdown/jev/dashboard_snapshot.py` | VIB-286 |

File names are One Earth's (`oneearth/jev/solutions/`); Drawdown's copies in `drawdown/jev/`
have the same roles.

## Build phases (Linear project P-VIB-14, regrouped 2026-12-21)

The work is built in five phases. Each one ends in a run that works, so progress can be
checked by running it, not by ticking off ported files.

| Phase | Done when | Issues |
| -- | -- | -- |
| **A. Update run works, on One Earth** | An update run with no new organizations rebuilds One Earth's 16 Dec export and Report 3 from vdl-tools with no differences. Report 3 includes the comparison with the previous run. | VIB-301 (PR #273 cleanup), VIB-290 (design note), VIB-295 (quote-and-cap guard), VIB-291 (inputs, full pass, deep pass as is), VIB-292 (checker, export), VIB-296 (run entry point), VIB-286 (standard comparison), VIB-294 (Reports 1, 3, 4), VIB-297 (One Earth onto the engine), VIB-304 (assessment in an update run) |
| **B. Drawdown on the same engine** | Drawdown's 14 Dec export and Report 3 rebuild exactly, and both repos' own copies are deleted | VIB-306 (Drawdown onto the engine), VIB-284 (fresh-eye review of the reports) |
| **C. Improve-and-re-tune run works** | An improve run reviews the taxonomy, reuses earlier scores and labels where nothing changed, asks each method choice again, re-tunes, tests once, and ends in the same assessment | VIB-293 (tuning toolkit), VIB-302 (carry labels forward), VIB-203 (taxonomy review), VIB-307 (Reports 0 and 2), VIB-303 (deep-pass strategy), VIB-280 (checker for the deepest level), VIB-281 ("minor" lines of work), VIB-305 (children in a parent's question) |
| **D. Climate Landscape switches over** | Climate Landscape maps new organizations through the engine, against an agreed bar, and the LLM walk is removed | VIB-289 (the bar), VIB-298 (side-by-side run), VIB-299 (switch-over) |
| **E. Skill and docs** | A new project can set up a mapping from the skill and a settings file alone | VIB-300 (skill moves to vdl-tools), VIB-231 with VIB-227 to VIB-230 (guidance for new projects), VIB-212 (how lessons get back into the skill) |

Order: A, then B, then C and D in either order; E alongside. A first run of a new taxonomy
is phase C with nothing to carry forward.

**Where this came from.** Three Linear projects covered this work: "General JEV taxonomy
mapping" (P-VIB-3, October), "Shared Jev + checker mapping engine in vdl-tools" (P-VIB-14)
and "Shared taxonomy-mapping reports" (P-VIB-13). They were merged into P-VIB-14 on
2026-12-21. Its duplicates were closed, and the October engine was superseded (VIB-288).
Scrape-enrich pipeline issues moved to their own backlog (P-VIB-15). Some issue
descriptions still use the old short names (S1 to S11, Q1, Q2); the project's description
maps them to issue numbers.

### Gaps found while planning (each is now handled)

1. **Carry forward earlier labels** (VIB-302, phase C). Needed for every "improve" run. Method Part C
   estimates a Drawdown taxonomy revision touches 9% of the working texts ($10.70 of $88.92),
   but assumes untouched answers don't move when the taxonomy changes elsewhere. Test that
   first.
2. **When to use a deep pass, and under which parents** (VIB-303, phase C). Today's step 2 scores the
   deepest level only under matched parents, which fits One Earth and Drawdown, whose
   deepest levels are large and below the target level. For the shared engine, work out:
   - when a deep pass pays at all. Compare the cost of scoring every pair at that level with
     the cost of scoring under parents only. With only levels 0 to 2, or a small deepest level,
     score everything in the full pass;
   - how wide the parent set should be: matched only, matched plus parents just below the
     band, or every parent. Measure how much each one raises the parents' recall (a deep match
     brings its parent back) against its extra cost, on the labelled samples. Check what it
     does to the parents' precision too;
   - what changes when the deep level is the target level (the band and the checker must
     cover it).
3. **A run record with a pointer to the previous run** (VIB-290 and VIB-296, phase A). The
   export's `run.json` and the run entry point's pinned method cover most of it; the pointer to "the previous run" is what lets Assess compare
   automatically.
4. **What Assess shows in an update run** (VIB-304, phase A). Test-sample numbers carry over unchanged;
   should an update also label a small spot-check of new organizations, and how many?
5. **Issue numbering.** The D, Q and S numbers repeated across projects (two D12s, two Q1s and
   two Q2s). The prefixes were dropped from the merged project's titles on 2026-12-21.
