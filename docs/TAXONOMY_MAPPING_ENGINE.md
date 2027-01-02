# Taxonomy mapping engine: the steps of one run

The plan (drafted 2026-12-21). Phase A is built (2026-12-26); its steps are listed under
[Build phases](#build-phases-linear-project-p-vib-14-regrouped-2026-12-21). The design note for the code is
[TAXONOMY_MAPPING_ENGINE_DESIGN.md](TAXONOMY_MAPPING_ENGINE_DESIGN.md) (VIB-290). It shows how one shared Jev + checker engine in
vdl-tools would run a taxonomy mapping for any project (Drawdown, One Earth, Climate
Landscape, a new taxonomy), and how the three Linear plans for it fit into one project.

The method itself is the one proven on Drawdown (14 Dec 2026 run) and One Earth (16 Dec 2026
run). Its full description is the `taxonomy-mapping-jev` skill
(`drawdown/.claude/skills/taxonomy-mapping-jev/`, to move here). This page shows the order
of the steps, what each run kind skips, and [what an improvement run decides](#an-improvement-run-step-by-step).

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

Orange boxes make paid calls; each one prints a quote, runs by itself under $1, and otherwise needs an approved cap. Blue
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
        prev["<b>1. Plan</b><br/>last run's tables and Report 4:<br/>pick what to change"]
        change{"<b>2. Inputs</b><br/>Change the<br/>taxonomy?"}
        review["<b>Taxonomy review</b><br/>new version of the taxonomy,<br/>with a crosswalk from the old one"]
        r0[["Report 0: taxonomy review"]]
        prompts{"<b>2. Prompts</b><br/>Approve the questions for Jev<br/>and the instructions for the<br/>labeller and the checker?"}
        score["<b>Score</b><br/>Jev on every text;<br/>only changed entries re-scored"]
        label["<b>Label the samples</b> (Opus)<br/>carry forward earlier labels where nothing changed;<br/>label only new or touched pairs"]
        rule["<b>3. Six decisions, in order</b><br/>target level, levels above,<br/>children of the target"]
        r2[["Report 2: tuning"]]
        test["<b>4. Test once</b><br/>on a fresh final sample"]
        adopt{"Adopt the<br/>new method?"}
        pin["Method pinned in the taxonomy's settings:<br/>taxonomy version, prompts, the six decisions"]

        prev --> change
        change -->|yes| review
        change -->|no| prompts
        review --> r0 --> prompts
        prompts -->|yes| score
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
    class kind,change,prompts,adopt,publish,deep decide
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
  worth it is an open question: VIB-303.
- **The six decisions** are mostly free on stored scores. Trying the checker on every pair the
  labeller read is a small paid step. Decision 1 needs new labels if the labeller hasn't seen the children.
- **The roll-up is tested, not assumed** (Eric, 2026-12-27). Today an organization gets every
  match from any of its lines of work or its description (the "union"). The alternative, "core
  first", uses the matches of its core lines of work; if there are none, those of its core and
  secondary lines; if there are still none, those of all its lines. Each improve run compares the
  two on the same labelled sample: precision and recall at each level, with ranges, and how deep the
  matches go. On all organizations it compares coverage (how many are matched, and their
  funding) and depth. It is free, because it uses stored scores, answers and labels.
  It asks two questions (Eric, 2026-12-27): is the match true, and is it central to the
  organization? The first uses the labels of the test sample. The second needs a small new set
  of labels, because today's labels count an entry as right when any one text supports it, which
  favors the union.
  First result, on the runs of December 2026, for whether matches are true: core first is slightly
  more precise and finds clearly fewer. Solution precision goes from 93.1% to 94.8% (Drawdown) and
  88.8% to 89.2% (One Earth, could be chance); recall goes from 79.7% to 64.9% and 76.0% to 60.7%.
  Most of the Solution matches it drops are right: 63 of 73, and 127 of 146. As many
  organizations are matched, but fewer reach a Solution (49.2% to 44.6%, and 71.8% to 68.6%). The
  description counts with the core lines here; counting it later loses more. The union stays
  for now. The "central" labels, and the choice between the two, are part of phase C (Eric,
  2026-12-27); the design is in VIB-293.
  Earlier tests disagree, depending on who judged. An LLM judge that read the whole
  organization agreed more with core first on Drawdown (517 of 600 verdicts against 500, Rich's
  test in October), and barely on One Earth (525 against 519, within noise). Blind labels of 500
  Drawdown organizations, which ask whether the entry is true, gave the union Solution recall
  +9 points (range +5 to +13) and precision -8 (-13 to -3). Details: drawdown `jev/DECISIONS.md`
  and oneearth `jev/activities/README.md`.
- **Children in a parent's question** (VIB-305) are two separate questions:
  - *What does the list mean?* Examples that widen the parent, or the complete list that limits it. The taxonomy decides
    this, so it is the same for every model, in the same words. It is checked when the prompts are approved.
  - *Do we list them?* This is decision 1. All three models see the list, or none does, so that they judge the same thing.
    One Earth's 16 December run left Jev out. The next run lists them for Jev too (Eric, 2026-12-18).

  Both are settings, and the run record stores them. Drawdown has so far left its Activities out of the Solution questions.
  Its one test (2026-11-16) showed them only to Jev, with no gain.
- **Assess in an update run.** The method has not changed, so the test-sample precision and
  recall are the same as the last tuned run. What can change is coverage, depth and funding on
  all organizations, which the standard comparison shows. It labels nothing
  new (decided 2026-12-26, VIB-304).

## An improvement run, step by step

Written on 2026-12-30, after the December runs. A first run follows the same steps, with nothing to carry forward.

| Step | What happens |
| -- | -- |
| **1. Plan** | Open the last run's tables. Look at what is weakest and what costs most. Pick what to change: an input, a prompt, or one or two decisions |
| **2. Check inputs and prompts** | If the text or the taxonomy is new, check that it beats the old one, on the same organizations with new labels. The project lead approves all three prompts before any paid call |
| **3. Decide, in order** | Go through the six decisions on about 500 labelled organizations. Change each one or keep it |
| **4. Test, then map everyone** | Compare old and new once, on about 400 new organizations. Then decide if the gain is worth the full cost |

**Approving the prompts.** The three prompts are Jev's questions, the labeller's instructions and the checker's instructions. Read all
three, even if nothing changed. Fix the labeller's first: rewording it later means paying for new labels.

- **Same rules:** do all three say the same thing about what counts as a match?
- **Children:** if a prompt lists them, does it say what the list means, in the same words as the others?
- **Fit:** do the field names, level names and examples still match the text and the taxonomy?
- **Mistakes:** do the last run's errors point to a confusing phrase?

Try new wording on about 5 organizations with hard cases. Then compare Jev's or the checker's new wording with the old one on the
labelled sample. For the labeller, the project lead reads the answers that changed, because its answers are what we measure against.

*Example:* One Earth's checker (`oc1e`) says to use the children "not as a list to match words against". Unlike the labeller's
instructions, it never says that the list is incomplete. Reading the prompts side by side shows this.

**The six decisions.** The target level is the level the run is tuned for: Solutions in both projects. Options go from
cheapest to costliest. Levels are nested, so a match always counts for its parents.

| About | Decision | Options | How to decide |
| -- | -- | -- | -- |
| Target level | 1. List the children? | No; yes, for all three models | More found? Also check that the list doesn't narrow the models: is work that fits none of the listed children still found? |
| Target level | 2. Which scores does the checker read? | Accept the Tuning Report's lower and upper cutoff, or change either one | A wider range finds more and costs more |
| Target level | 3. Leave out some lines of work? | Core lines only; all but minor lines; all lines | After decision 2, because it depends on the checker's answers. Lines also share out the funding |
| Levels above | 4. Do these levels need a checker? | No: Jev's scores plus the parents of every match; yes, on the level just above | Is a level above right much less often than the target level? |
| Children of the target | 5. Which children do we ask about? | Those under matched entries; under all entries with the same parent as a match; under all entries Jev scored 0.1 or more | The first only adds depth. The others can also find missed entries: a child that is kept always adds its parent, even where the checker said no to the parent (Eric, 2026-12-30; not built) |
| Children of the target | 6. Which children do we keep? | Those above one Jev cutoff; or a lower and an upper cutoff, with the checker reading what is between | Choose the cutoffs as in decision 2. Set them separately for children that would add a parent, because a wrong one adds a wrong parent (Eric, 2026-12-30; not built, not tested). How much does this level matter to the project? One Earth, 400 test organizations: keeping children at Jev 0.8 or more outside matched Solutions added 201 Solutions, 54 of them right |

**A change can win in two ways:**

- **Better:** precision or recall rises at least 3 points and the other falls no more than 1, or both rise, by at least 4 together. No
  other level falls more than 2. The project lead decides if the gain is worth the extra cost.
- **Cheaper:** it saves money. The target level falls no more than 1 point, other levels no more than 2, coverage and depth no
  more than 1.

What to redo after each change, and how the run is tracked, is in the
[design note](TAXONOMY_MAPPING_ENGINE_DESIGN.md#how-an-improvement-run-is-tracked-2026-12-30-not-built).

## Where each step's code comes from

| Block | Step | Code | Issue |
| -- | -- | -- | -- |
| Map | Inputs, taxonomy loading, Jev full pass and deep pass | engine: `inputs.py`, `extraction.py`, `taxonomy.py`, `jev_scoring.py` | VIB-291 |
| Map | When to use a deep pass, and under which parents | engine setting `deep_pass_from` (One Earth: parents Jev scored 0.1 or more; Drawdown: matched parents only) | VIB-303 |
| Map | Band checker, match rule, roll-up, export | engine: `band_checker.py`, `match_rules.py`, `export.py` | VIB-292 |
| Map | One entry point for a pipeline | engine: `run_mapping.py`, `run_record.py` | VIB-296 |
| All | Quote-and-cap guard on every paid step | engine: `paid_steps.py` | VIB-295 |
| Tune | Samples, labellers, rule search, the checker's band | engine: `samples.py`, `labeller.py`, `deepest_labeller.py`, `rule_search.py`, `band_choice.py`, `tuning_measures.py` | VIB-293 |
| Tune | Roll-up: every line of work, or core first | engine: compared in `tuning_measures.py` and shown in Report 2. The export uses every line | VIB-293 |
| Tune | Taxonomy review | `taxonomy_review_inputs.py`, `_findings.py`, `_report.py` | VIB-203 |
| Tune | Carry forward earlier labels | none yet (method Part C, untested) | VIB-302 |
| Tune | Children in a parent's question, as a setting | engine setting `children_in_question`; Drawdown's test is `activity_examples_test.py`, in its git history | VIB-305 |
| Assess | Reports 1, 3 and 4, progress page, page style | engine: `reports/` | VIB-294 |
| Tune | Report 2 | engine: `tuning_report.py`, `tuning_charts.py`; words in each project's `tuning_choices.py` | VIB-307 |
| Tune | Report 0 | `taxonomy_review_report.py` | VIB-307 |
| Assess | Standard comparison and dashboard check | engine: `reports/comparison.py`. The script that copied the dashboard's mapping is Drawdown's `dashboard_snapshot.py`, in its git history at `a03b7ad` | VIB-286 |

"Engine" is `vdl_tools/shared_tools/taxonomy_mapping/engine/`. The Tune scripts are One Earth's
(`oneearth/jev/solutions/`). One Earth's old Map and Assess scripts are in its git history at commit `4b80edc`, and all of
Drawdown's old scripts are in its history at `a03b7ad`.

## Build phases (Linear project P-VIB-14, regrouped 2026-12-21)

The work is built in five phases. Each one ends in a run that works, so progress can be
checked by running it, not by ticking off ported files.

| Phase | Done when | Issues |
| -- | -- | -- |
| **A. Update run works, on One Earth** | An update run with no new organizations rebuilds One Earth's 16 Dec export from vdl-tools with no differences, and Report 3 with the same numbers (its layout is new). Report 3 includes the comparison with the previous run. | VIB-301 (PR #273 cleanup), VIB-290 (design note), VIB-295 (quote-and-cap guard), VIB-291 (inputs, full pass, deep pass as is), VIB-292 (checker, export), VIB-296 (run entry point), VIB-286 (standard comparison), VIB-294 (Reports 1, 3, 4), VIB-297 (One Earth onto the engine), VIB-304 (assessment in an update run) |
| **B. Drawdown on the same engine** | Drawdown's 14 Dec export rebuilds exactly, Report 3 has the same numbers, and both repos' own copies are deleted | VIB-306 (Drawdown onto the engine), VIB-284 (fresh-eye review of the reports), VIB-308 (copy a finished run to S3) |
| **C. Improve-and-re-tune run works** | An improve run reviews the taxonomy, reuses earlier scores and labels where nothing changed, asks each method choice again, re-tunes, tests once, and ends in the same assessment | VIB-293 (tuning toolkit), VIB-302 (carry labels forward), VIB-203 (taxonomy review), VIB-307 (Reports 0 and 2), VIB-303 (deep-pass strategy), VIB-280 (checker for the deepest level), VIB-281 ("minor" lines of work), VIB-305 (children in a parent's question) |
| **D. Climate Landscape switches over** | Climate Landscape maps new organizations through the engine, against an agreed bar, the LLM walk is removed, and Zein's draft (climate-landscape #73) is moved to the engine or closed | VIB-289 (the bar), VIB-298 (side-by-side run), VIB-299 (switch-over) |
| **E. Skill and docs** | A new project can set up a mapping from the skill and a settings file alone | VIB-300 (skill moves to vdl-tools), VIB-231 with VIB-227 to VIB-230 (guidance for new projects), VIB-212 (how lessons get back into the skill) |

**The steps of phase A.** Each one ends with a check against One Earth's stored 16 December run. The checks
and their results are in the [design note](TAXONOMY_MAPPING_ENGINE_DESIGN.md#what-was-checked).

| Step | Issue | Status (2026-12-26) |
| -- | -- | -- |
| 1. Quote-and-cap helper | VIB-295 | built |
| 2. Settings, taxonomy and inputs | VIB-291 | built |
| 3. Match rule and export | VIB-292 | built |
| 4. Jev passes and band checker | VIB-291, VIB-292 | built |
| 5. Entry point and run record | VIB-296 | built |
| 6. Reports 1, 3 and 4, with the comparison | VIB-294, VIB-286 | built |
| 6a. Page style and Report 1 (inputs) | VIB-294 | built |
| 6b. Report 3 (mapping quality), with the dashboard comparison | VIB-294, VIB-286 | built |
| 6c. The comparison with the previous run, in Report 3 | VIB-286 | built |
| 6d. Topics and Report 4 (improvement suggestions) | VIB-294 | built |
| 6e. Progress page | VIB-294 | built |
| 6f. Report 3's simpler layout: headline numbers first, detail on click | VIB-284 | built |
| 6g. Report 4's simpler layout: headline numbers first, detail on click | VIB-284 | built |
| 6h. Report 1's simpler layout: headline numbers first, detail on click | VIB-284 | built |
| 6i. Report 1 covers inputs only and can run before the mapping; costs and match rates move to Report 3 | VIB-284 | built |
| 7. One Earth switches over and its own copies are deleted | VIB-297 | built |
| 7a. One Earth's settings and checker instructions, in the engine's form | VIB-297 | built |
| 7b. The 16 December run gets its run record, its costs and a fixed copy of the dashboard's mapping | VIB-297 | built |
| 7c. Two short scripts: one for an update run, one for the reports | VIB-297 | built |
| 7d. The tuning scripts stop using the files that will be deleted | VIB-297 | built |
| 7e. Everything rebuilt from oneearth and compared; then the copies are deleted | VIB-297 | built |
| 7f. README, decision log and progress page updated | VIB-297 | built |

**The steps of phase B (approved by Eric, 2026-12-26).** Each one is checked against Drawdown's stored 14 December
run, with no paid calls. The results are in the
[design note](TAXONOMY_MAPPING_ENGINE_DESIGN.md#for-phase-b-drawdown).

| Step | Issue | Checked by | Status |
| -- | -- | -- | -- |
| 1. Drawdown's settings and checker instructions, in the engine's form | VIB-306 | Same entries, questions and checker requests | built |
| 2. The 14 December run gets an engine run folder: its tables, run record, costs, labels, and a fixed copy of the dashboard's mapping in today's names | VIB-306, VIB-286 | The engine accepts the stored questions and checker pairs | built |
| 3. The export, plus a short script that writes the four files Drawdown's dashboard and Climate Landscape read | VIB-306 | Same paths, funding shares and columns as the published files | built |
| 4. Reports 1, 3 and 4 and the progress page, in the engine's layout | VIB-306, VIB-284 | Same numbers as Drawdown's own reports; pages rendered and looked at | built |
| 5. Two short scripts: one for an update run, one for the reports | VIB-306 | An update with no new organizations changes nothing | built |
| 6. The old scripts are deleted; README, decision log and mapping skill updated | VIB-306 | Steps 3 to 5 run again after the deletion | built |

**The steps of phase C (proposed 2026-12-27).** Eric approved steps 1, 2 and 4 the same day, and they are built and checked
([results](TAXONOMY_MAPPING_ENGINE_DESIGN.md#for-phase-c-tuning)). The others are not approved yet. Steps 1 to 5 use stored scores, labels and
checker answers, so they cost nothing. Any step of $1 or more waits for approval.

| Step | Issue | Checked by | Paid calls |
| -- | -- | -- | -- |
| 1. Samples and labellers: draw the samples, label them, and label the deepest level. Each taxonomy keeps its own answer rules | VIB-293 | One Earth's December samples, requests and labels come out the same | none |
| 2. Rule search and the checker's band, in one place | VIB-293 | Both projects' bands are measured again. One Earth: 0.2 to 0.85, the adopted one. Drawdown: 0.2 to 0.85; the adopted one is 0.2 to 0.9, chosen with an earlier rule | none |
| 3. The other method choices, measured on the same labels: the roll-up (is the match true?), how much "minor" lines count, and which parents a deep pass covers | VIB-293, VIB-281, VIB-303 | The numbers already recorded in the issues | none |
| 4. Report 2 (tuning), in the simpler layout: the suggested method first, then one section for each of the six decisions (why we looked, what we tried, where it stands), which stays as the tuning goes on ([method](TAXONOMY_MAPPING_ENGINE_DESIGN.md#for-phase-c-tuning)). | VIB-307 | Same numbers as the approved mock-up; Drawdown's page built too; pages rendered and looked at | none |
| 5. The improvement run's tables, one set per project: inputs and prompts, then the six decisions, each with the last run's choice, its status, what it found and an idea for the next run ([plan](TAXONOMY_MAPPING_ENGINE_DESIGN.md#how-an-improvement-run-is-tracked-2026-12-30-not-built)). The three prompts are shown side by side for approval. The old tuning scripts are deleted | VIB-293, VIB-305 | Steps 1 to 4 run again after the deletion | none |
| 6. Is a match central to the organization? Label a small new set, then choose the roll-up and how "minor" lines count | VIB-293, VIB-281 | Eric labels 20 organizations blind | trial under $1; about $9 to $13 in all |
| 7. Carry earlier labels forward when the taxonomy changes | VIB-302 | 50 untouched texts labelled again give the same answers | about $2 to $3 |
| 8. Taxonomy review and Report 0, which also run on a taxonomy with no mapping | VIB-203, VIB-307 | It finds the 36 cases found by hand in Drawdown's 25 November taxonomy | quoted first |

Step 8 doesn't depend on the others. A checker for the deepest level (VIB-280) is left out for now: that level
doesn't move funding, and a full run would need about 100,000 calls. Phase C ends with the tools checked on December's data. The first real
improve run is a separate decision, with its own quote.

**Phase D: start from Zein's draft, climate-landscape #73** (Eric, 2027-01-01). Climate Landscape will use this engine. The draft does
the same job with the October mapper (`activity_jev`), which was deleted on 2027-01-01 (#279), so it can't run on today's vdl-tools. Before
building anything, go through it with Zein:

- **Replace:** its calls to `activity_jev` with the engine.
- **Look at keeping:** One Earth and Drawdown can each run alone; results go to a separate folder until they are approved; files keep the
  names and columns the dashboard reads; and its tests.
- **Then:** update the draft or close it, so that only one version is left.

**Phase E: the skill moves here, then one cleanup of the docs** (Eric, 2026-12-31). The skill began in the drawdown repo, but it
is for any taxonomy, so it should live with the engine (VIB-300). When the engine is finished, one cleanup leaves the smallest set
of docs that is easy to keep up to date, with each thing written once:

- **Process page:** what happens, who decides what, and what each report shows.
- **Skill:** how to do each step, and the traps. It points to the page and the code instead of repeating them.
- **Engine docs:** the code, its settings and what was checked. The finished build phases go.
- **Each project:** its settings, decisions, findings and results.

To settle before the move: vdl-tools is public. The skill also holds project costs and findings (mostly `references/lessons.md`), so
decide which parts stay in the private project repos. The earlier draft plan suggested VDL's private plugin repo for this reason.
Until the cleanup, [the engine folder's checklist](../vdl_tools/shared_tools/taxonomy_mapping/engine/CLAUDE.md) keeps them aligned.

Order: A, then B, then C and D in either order; E alongside. A first run of a new taxonomy
is phase C with nothing to carry forward.

**Where this came from.** Three Linear projects covered this work: "General JEV taxonomy
mapping" (P-VIB-3, October), "Shared Jev + checker mapping engine in vdl-tools" (P-VIB-14)
and "Shared taxonomy-mapping reports" (P-VIB-13). They were merged into P-VIB-14 on
2026-12-21. Its duplicates were closed, and the October engine was superseded and deleted (VIB-288; its code is in
vdl-tools' git history at `67823a7`).
Scrape-enrich pipeline issues moved to their own backlog (P-VIB-15). Some issue
descriptions still use the old short names (S1 to S11, Q1, Q2); the project's description
maps them to issue numbers.

### Open questions (details in each issue)

- **Carry earlier labels forward** in an improve run, after testing that untouched answers
  stay the same: VIB-302 (phase C).
- **When to use a deep pass, and under which parents:** VIB-303 (phase C).
- **Which lines of work place an organization:** the roll-up test is part of VIB-293, and how much
  "minor" lines count is VIB-281 (phase C).
- **Whether to list a parent's children,** asked again in every improve run (decision 1):
  VIB-305 (phase C).
