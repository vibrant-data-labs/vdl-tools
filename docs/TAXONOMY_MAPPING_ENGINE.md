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
- **Assess in an update run.** The method has not changed, so the test-sample precision and
  recall are the same as the last tuned run. What can change is coverage, depth and funding on
  all organizations, which the standard comparison shows. Whether an update run should also
  label a small spot-check of the new organizations is an open decision (see below).

## Where each step's code comes from

| Block | Step | Code today | Planned issue |
| -- | -- | -- | -- |
| Map | Inputs, taxonomy loading, Jev full pass and deep pass | `oe_jev.py`, `jev_drawdown.py`, `build_inputs.py`, `score_step1.py`, `score_step2.py` | VIB-291 (S2) |
| Map | When to use a deep pass, and under which parents | `score_step2.py` (matched parents only) | VIB-303 |
| Map | Band checker, match rule, roll-up, export | `band_checker.py`, `export_full.py` | VIB-292 (S3) |
| Map | One entry point for a pipeline | none yet | VIB-296 (S7) |
| All | Quote-and-cap guard on every paid step | repeated in every paid script | VIB-295 (S6) |
| Tune | Samples, labellers, rule search | `core_labeller.py`, `sub_term_labeller.py` / `activity_labeller.py`, `rule_search.py` | VIB-293 (S4) |
| Tune | Taxonomy review | `taxonomy_review_inputs.py`, `_findings.py`, `_report.py` | VIB-203 (D16) |
| Tune | Carry forward earlier labels | none yet (method Part C, untested) | VIB-302 |
| Assess | Reports 0 to 4, progress page, page style | `*_report.py`, `overview_page.py`, `page_style.py` | VIB-294 (S5) + VIB-287 |
| Assess | Standard comparison and dashboard check | Report 3 dashboard sections; `drawdown/jev/dashboard_snapshot.py` | VIB-286 |

File names are One Earth's (`oneearth/jev/solutions/`); Drawdown's copies in `drawdown/jev/`
have the same roles.

## One project instead of three (done in Linear, 2026-12-21)

Three Linear projects covered this work, with overlaps:

- **P-VIB-3, General JEV taxonomy mapping** (October): the October engine (`activity_jev`,
  D1 to D12), adoption decisions (Q5, Q6), and the skill work (D16 to D24, Q9).
- **P-VIB-14, Shared Jev + checker mapping engine in vdl-tools** (21 Dec): port the December
  method (S1 to S11) and the switch-over in Climate Landscape (Q1, Q2).
- **P-VIB-13, Shared taxonomy-mapping reports** (21 Dec): one report module and the standard
  comparison (VIB-284 to VIB-287).

Kept: **P-VIB-14** (renamed "Taxonomy mapping engine in vdl-tools"), with one
milestone per block of the diagram; the rest were moved or closed as shown.

| Milestone | Issues | Change |
| -- | -- | -- |
| **1. Decide** | Q1 VIB-288 (October engine), Q2 VIB-289 (bar and switch-over) | Q2 absorbs Q5 VIB-76, Q6 VIB-77 and the approval part of D10 VIB-87. New: VIB-304, what Assess shows in an update run. |
| **2. Design** | S1 VIB-290 | Merge VIB-285 (report design) into S1: one design note for settings, run kinds and the run record. VIB-284 (fresh-eye review of the reports) is its input. |
| **3. Map** | S2 VIB-291, S3 VIB-292, S6 VIB-295, S7 VIB-296, VIB-303 (deep-pass strategy) | S2 ports the full pass and the deep pass as settings (full-pass depth; parents for the deep pass), not as fixed steps 1 and 2. S7 also takes the run kind (update, improve, first run) and always ends in Assess. |
| **4. Assess** | VIB-286, S5 VIB-294, VIB-284 | Merge VIB-287 (move projects onto the shared reports) into S5 and S8: they are the same port. Close D8 VIB-85 as replaced by VIB-286 and S5. |
| **5. Tune** | S4 VIB-293, D16 VIB-203, VIB-302 (carry forward earlier labels) | The new issue tests method Part C's untested assumption first: re-label 50 untouched texts and compare with their old answers. D2 VIB-79 (freeze evaluation evidence) folds into it. |
| **6. Adopt** | S8 VIB-297, S9 VIB-298, S10 VIB-299 | S8's rebuild checks replace D11 VIB-89 and D12 VIB-90; S10's rollback replaces D10 VIB-87. |
| **7. Skill and docs** | S11 VIB-300, D24 VIB-231 (D20 to D23), Q9b VIB-212 | Q9a VIB-211 is answered by this project (the skill lives with the code in vdl-tools); Q9c VIB-213 becomes "one skill, split by the three blocks". D23's starter kit shrinks to a settings template once the engine exists. |
| Before all | R1 VIB-301 (cleanup of PR #273) | Unchanged. |

Q1 was decided "supersede" (Eric, 2026-12-21), so the October engine issues are closed as
replaced: D1 VIB-78, D4 VIB-81, D5 VIB-82, D6 VIB-83, D7 VIB-84, D9 VIB-86. The October engine
code goes once S2 and S3 land; `STATE_FIELDS_V2`, `build_activity_subjects` and
`one_earth/questions.py` stay.

**Leave outside this project** (inputs to it, or separate questions): activity extraction
(D3 VIB-80, D13 VIB-122, D14 VIB-184), and website and cohort checks (D18 VIB-204,
D19 VIB-226). They stay in P-VIB-3 for now; its closed issues carry the `to-archive` label.

### Gaps the plans don't cover yet

1. **Carry forward earlier labels** (Tune). Needed for every "improve" run. Method Part C
   estimates a Drawdown taxonomy revision touches 9% of the working texts ($10.70 of $88.92),
   but assumes untouched answers don't move when the taxonomy changes elsewhere. Test that
   first.
2. **When to use a deep pass, and under which parents** (Map). Today's step 2 scores the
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
3. **A run record with a pointer to the previous run** (Map). S3's `run.json` and S7's pinned
   method cover most of it; the pointer to "the previous run" is what lets Assess compare
   automatically.
4. **What Assess shows in an update run** (Decide). Test-sample numbers carry over unchanged;
   should an update also label a small spot-check of new organizations, and how many?
5. **Issue numbering.** The D, Q and S numbers repeat across projects (two D12s, two Q1s and
   two Q2s). Dropping the prefixes in the merged project, or renumbering, would avoid mix-ups.
