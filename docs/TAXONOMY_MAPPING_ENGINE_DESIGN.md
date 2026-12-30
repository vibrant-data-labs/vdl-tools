# Taxonomy mapping engine: design note (VIB-290)

How the shared engine in `vdl_tools/shared_tools/taxonomy_mapping/engine/` is built, and why. The steps of one
run and the build phases are in [TAXONOMY_MAPPING_ENGINE.md](TAXONOMY_MAPPING_ENGINE.md).

**Status (2026-12-27).** Phases A and B are built: One Earth and Drawdown map and report with the engine. Of phase C (tuning),
steps 1, 2 and 4 are built. No paid call has been made through the engine yet. The longer
notes made while building are in this file's git history (commit `7eedaab`).

## Summary

- **One plain settings object per taxonomy**, passed to every function. The engine never names a level or an entry.
- **Each run has its own folder**, with a record (`run.json`) of its method, costs, sources and the run before it.
- **An update run looks for each answer in three places**, in this order: the previous run's stored files, the shared
  cache, a paid call.
- **Every paid step prints a quote.** Under $1 it runs; otherwise it needs an approved cap.
- **Reports 1, 3 and 4 and the progress page** come from the same code for every project.

## Modules

| Module | Holds |
| -- | -- |
| `settings.py` | `MappingSettings`, the settings object |
| `paid_steps.py` | Quote, cap, retries and spending record for any paid step |
| `taxonomy.py` | Loads and checks the workbook; builds Jev's questions |
| `inputs.py` | Organizations and their texts |
| `extraction.py` | Lines of work of new organizations (paid) |
| `jev_scoring.py` | Jev's full pass and deep pass (paid) |
| `band_checker.py` | The checker's requests and answers (paid) |
| `match_rules.py` | The plain cutoff rule and the three-zone rule |
| `samples.py` | Tuning: draws the trial, working and test organizations |
| `labeller.py`, `deepest_labeller.py` | Tuning: the reference labels (paid) |
| `rule_search.py` | Tuning: tries other rules on Jev's scores, without a checker |
| `band_choice.py` | Tuning: which scores the checker should read (one paid step) |
| `tuning_measures.py` | Tuning: measures each choice and saves its numbers in the run's `tuning` folder |
| `export.py` | Paths, stopped lines, funding split, dashboard files |
| `run_mapping.py` | The entry point |
| `run_record.py` | The run record, and reading an earlier run |

In `reports/`:

| Module | Holds |
| -- | -- |
| `page_style.py` | Style, charts as SVG, hover text, and the large numbers and bars at the top of each report |
| `inputs_report.py` | Report 1 |
| `tuning_report.py`, `tuning_charts.py` | Report 2: the page and its charts |
| `quality_report.py`, `quality_headline.py`, `quality_charts.py` | Report 3: the page and its folded parts, its top, its charts |
| `improvement_report.py`, `improvement_headline.py`, `improvement_charts.py` | Report 4, split the same way |
| `measures.py` | Test-sample labels, precision and recall with ranges, depth |
| `error_groups.py` | Why mistakes happen |
| `comparison.py` | The comparisons with the previous run and with an earlier mapping |
| `text_sources.py` | What text each organization is mapped from (Reports 1 and 3) |
| `stopped_work.py` | Work that stops above the checked level (Report 4 and its topics) |
| `subject_topics.py` | Groups and names the subjects of stopped work (paid) |
| `progress_page.py` | The progress page |

The website text an extraction reads is built by `shared_tools/activity_extraction/website_text.py`.

**What stays in each project:** its settings, its checker instructions (word for word, by version), its decision log,
what a person writes for one run's reports (notes, links, questions for the taxonomy's owner), and two short scripts
that open in PyCharm and run with ▶: one for an update run, one for the reports. One Earth's are `update_run.py` and
`build_reports.py` in `oneearth/jev/solutions/`.

## Settings per taxonomy

| Group | Settings | One Earth | Drawdown |
| -- | -- | -- | -- |
| Names | project, taxonomy name, owner | One Earth | Drawdown |
| Levels | names, workbook sheets, deepest level | Pillar, Sub-Pillar, Solution; Sub-Term | Sector, Cluster, Solution; Activity |
| Taxonomy version | entry id prefixes per workbook, exclusions, not-recommended flag | `p`, `ps` | its own prefixes |
| Questions | wording, version, request groups | 1 request per text | 3 requests per text |
| Children in the parent's question | left out, examples or complete list; one value each for Jev, labeller and checker | Jev: left out. Checker and test labels: examples | left out in all three |
| Deep pass | which parents it scores under | parents Jev scored 0.1 or more | matched parents only |
| Checker | model, effort, version, instructions, band | `oc1e`, 0.2 up to 0.85 | `c3`, 0.2 up to 0.9 |
| Match rule | plain cutoffs, deepest-level cutoff | 0.7, 0.5, 0.6; 0.8 | the same |
| Export | count per text, stopped-line cutoff, file names, "(other)" labels | 1 each; 0.2 | 1 each; 0.2 |
| Reports | label colors, middle entries shown in a chart, two rules for Report 4's missing entries | 15 entries; both rules on | 12 entries; both off |

The workbook's path, the approved caps and one run's own words are passed in, not kept in the settings. Report cutoffs
that both projects share are constants at the top of each report's module.

- **The three models can use different choices for children only on purpose.** One Earth's 16 December run did, so it is
  recorded that way. New settings with different choices stop unless they say it is intended (VIB-305).
- **"Complete list" has no wording yet.** Building Jev's questions with it stops with a message.
- **The choice covers one level:** the deepest entries in the question of the level above.

## Run kinds

| Step | Update | Improve and re-tune | First run |
| -- | -- | -- | -- |
| Inputs, Report 1 | yes | yes | yes |
| Tune (review, score samples, label, choose the rule, test) | no | yes | yes |
| Map (full pass, checker, deep pass, export) | yes | yes | yes |
| Assess (Reports 3 and 4) | yes, with the last test's precision and recall | yes | yes, without a previous run |

Only the update run is built. The other two stop with a clear message until phase C. An update run stops if anything
that can change a result differs from the previous run, and names what differs.

The organizations are passed in as a table, so a run can keep its own list when the shared pool changes.

## Quote and cap

1. Count what is already answered, and quote only the rest.
2. Under $1, earlier tries included, the step runs with a cap of $1 (Eric, 2026-12-26). Otherwise it needs an approved
   cap and `run=True`. A cap of 0 keeps even a small step from running.
3. Stop if the quote plus what earlier tries spent is above the cap.
4. Make the calls in batches. Stop before a batch that would pass the cap, and after a batch with no answers at all (an
   outage). A failed call is tried up to 3 times over reruns.
5. List what still failed, and write `paid_<step>.json` in the run's folder.

**An entry the checker left out is not a failed call.** The 16 December run has 9 pairs without an answer though all
their calls succeeded. A rerun finds the stored answer and never fills the gap. They count as not matched.

## The activity extraction in an update run

`run_mapping` starts from the previous run's extraction, or one it is given. It reads only organizations that are in
neither, and saves the combined extraction in the run's folder.

- **It doesn't scrape.** Scrape new organizations' websites first. The run prints how many have no stored text; those
  are read from their description, or not at all.
- **The website comes first, the description second.** A website that gives no lines of work, or shows another
  organization, is replaced by the description.
- **Organizations of the previous run are not read again**, even if their website has changed.
- **It stops** if the starting extraction used another prompt or model, or lacks organizations that had lines of work.

## Reports

Every report has the same shape: a title that says what it is, a few large numbers, the main results with one chart each,
and what to know before acting. Everything else opens on click. Nothing is written that the run's numbers don't show.

**Report 1, inputs** reads only the organizations and their texts, so it can be built before the mapping. It ranks fixes
by number of organizations, because by funding one organization (Tesla, $50.1B of $58.5B) set the order. It writes
`text_to_fix.csv`.

**Report 3, mapping quality.** "Higher" and "lower" appear only when the 95% range of the change, measured on the same
organizations, excludes zero. What it compares with depends on the run:

| Run | Compared with |
| -- | -- |
| First mapping, with an earlier one to compare | The earlier mapping, by date |
| First mapping, nothing earlier | Nothing; the large numbers show their 95% range |
| Update run | The previous run. Accuracy is the last test's, with its date |

In an update run, new organizations and those missing from the data are counted apart from the ones in both runs.

**Report 4, improvement suggestions.**

- Middle entries (Sub-Pillars) are ranked by share of their own organizations, not by size. One with fewer than 100
  organizations gets a warning.
- It doesn't claim that an entry is missing. In the 28 tested cases of specific work with no Solution, none truly lacked
  one.
- Two entries overlap when at least half of the smaller one's texts also match the larger one (Eric, 2026-12-26).
- `better_text_candidates.csv` lists the organizations whose every stop, or every line of work, is too vague.

**Topics are approximate.** One Earth's 16 December topics were grouped without fixed random numbers. Grouped again from the
same data, only 11 to 48 of the 37 to 73 groups in each of the four largest Sub-Pillars came out the same. The engine
fixes the random numbers, so a re-run finds the same groups, but a topic's count is still not exact. The step costs
about a cent. An update run makes the topics at its end; their cost is not in Report 3's cost table yet.

## What was checked

All on 2026-12-26, against One Earth's stored 16 December run (16,868 organizations, 87,355 texts), with no paid calls.

| Step | Issue | Result |
| -- | -- | -- |
| 1. Quote-and-cap helper | VIB-295 | Tests only: stops at the cap, counts earlier spending |
| 2. Settings, taxonomy, inputs | VIB-291 | Same entries, questions, organizations and texts. Drawdown's workbook also gives its own 170 entries, 1,516 Activities and 3 question sets |
| 3. Match rule and export | VIB-292 | All 9 export files identical |
| 4. Jev passes and checker | VIB-291, VIB-292 | 9,783,760 full-pass scores, 3,517,740 deep-pass scores and 176,592 checker pairs: 0 differ |
| 5. Entry point and run record | VIB-296 | Update run with no new organizations: all 9 files identical. The same with 600 organizations treated as new, and with 568 also taken out of the extraction |
| 6. Reports 1, 3, 4 and the progress page | VIB-294, VIB-286, VIB-284 | Same numbers as One Earth's own pages, before the layouts were simplified with Eric |
| 7. One Earth switches over | VIB-297 | Everything above, run from oneearth after its 11 old files were deleted |

**Not checked:**

- **A real paid update.** Only the helper's tests cover the call path.
- **The paid calls of One Earth's labelling scripts**, which now import the engine.

**The quotes are estimates.** Jev's are fitted on One Earth's 506,199 stored requests; on Drawdown's they are 12% (full
pass) and 7% (deep pass) too high. The extraction's is 11% too high on 1,500 answers it was not fitted on.

## Known traps

- **The cache keeps one answer per prompt, request id, model and options.** A second text under the same id replaces the
  first answer. A test of 18 December used the full run's ids and replaced 477 of its checker answers, which is why the
  previous run's files are read first. Give every test, and every second text of an organization, its own id.
- **A missing score reads as 0** in the match rule, so `run_mapping` stops when a text has no full-pass scores.
- **One Earth's run is dated 20 December.** Its export was made after the Sub-Terms were added. "16 December" is the date
  of its workbook and of its report folder.
- **One Earth's dashboard comparison reads a fixed copy** of the earlier mapping, kept with the run, because the pool
  table it came from can change.
- **Later runs are not backed up.** The 16 December run's folder has a full copy at
  `s3://shared-data-new/oneearth/solutions_jev/activity_extraction_v2/`.

## For phase B: Drawdown

The steps are in [the plan](TAXONOMY_MAPPING_ENGINE.md#build-phases-linear-project-p-vib-14-regrouped-2026-12-21).

**What was checked (2026-12-26, no paid calls).** Drawdown's 14 December run has a new folder in the engine's form. The old
folder and the published files on S3 are unchanged.

- **Inputs:** the engine builds the same 87,355 texts for the same 16,868 organizations.
- **Questions and checker:** the same questions and checker instructions, the same 84,004 checker pairs, and the same request
  text in all 3,000 requests compared.
- **Export:** the same 36,566 paths, funding shares and texts behind each path. The Drawdown dashboard's own loader reads the new
  files.
- **Report 3:** the same accuracy and coverage as Drawdown's own report, and the same comparison with the dashboard.
- **Update run:** with no new organizations, all 13 export and dashboard files come out identical, with no new calls.

**What differs from the published export:**

- **`prob`** on 1,250 paths that stop at a Cluster. Drawdown's could hold the score of a Solution that was not kept; the engine's
  is the Cluster's own score. Neither dashboard reads this column.
- **The "Why this match?" text** and the words in `text_status` and `mapping_status`.

**What Drawdown keeps for itself:** `jev/dashboard_files.py` turns the engine's export into the four files both dashboards read:
a column called `Activity`, three more Solution columns, and the full organization table.

**The old scripts are deleted.** `drawdown/jev/` had 65 (24,947 lines). The engine replaces 9 of them. The tuning scripts
imported 4 of those 9 and a chain of older ones, so they couldn't stay when the 9 went. Everything is in Drawdown's history at
commit `a03b7ad`. The export, dashboard files, reports and update run were checked again after the deletion.

**Decisions (Eric, 2026-12-26):**

1. **Old scripts:** delete them all and note the commit, as for One Earth. Until phase C, Drawdown has no tuning scripts of its
   own. The labels, decision log and reports stay.
2. **`prob` and the wording:** accept the engine's.
3. **The comparison with the 27 November round:** left out of the new Report 3, because the two rounds used different test
   samples and labelling instructions. The dashboard comparison is kept.

## For phase C: tuning

**Steps 1 and 2 are built (2026-12-27).** A project sets its sample sizes, seed, and labeller instructions in
`TuningSettings`, apart from `MappingSettings`, because an update run doesn't need them. Checked on stored data, with no paid
calls:

| Part | Checked against | Result |
| -- | -- | -- |
| Samples | One Earth's 905 organizations | The same, in the same order |
| Labeller | One Earth: 6 label sets, 7,229 answers from the cache. Drawdown: its v7 labels, 2,701 answers | Same requests (One Earth), answers and labels, per text and per organization |
| Deepest level | One Earth's 1,803 calls on Sub-Terms | Same instructions, labels, and precision and recall at 7 cutoffs |
| Rule search | 25,630 rules in each project | Same precision and recall for every rule |
| Band, One Earth | December's Report 2 | 0.2 to 0.85 again; 88.6% precision and 75.5% recall on held-out halves |
| Band, Drawdown | Its choice of 14 December | See below |

**Drawdown's band.** The engine's rule picks 0.2 to 0.85. The adopted band is 0.2 to 0.9. The two are nearly the same: 89.9% and
90.6% precision, 73.7% and 73.5% recall. The rule Drawdown used then (the most right matches with precision not clearly below that of
0.25 to 0.9) picks 0.15 to 0.9 here too, as its decision log says. Eric then raised the floor to 0.2, because of the cost.

**The floor rule** (Eric, 2026-12-27): the highest floor that finds 90% of the extra right matches. "Extra" means found by the
floor of 0.1 but missed by the floor of 0.5. It replaces the rule in One Earth's old script, which stopped where a step cost more
than 2.5 times the step above it, for each extra right match. One step can rest on 2 to 5 right matches, so that rule's floor moved
when other organizations were drawn. On all organizations both rules pick 0.2 in both projects. On 200 random halves:

| Floor rule | One Earth: halves that pick 0.2 | Drawdown | One Earth: recall on the other half | Drawdown |
| -- | -- | -- | -- | -- |
| Finds 90% of the extra right matches (used) | 84% | 89% | 75.2% | 73.6% |
| Where the cost jumps (old) | 26% | 10% | 73.5% | 68.8% |
| Each extra right match is worth $0.30 (not used) | 79% | 81% | 75.1% | 73.2% |

- Precision on the other half is 0.4 (One Earth) and 0.8 points (Drawdown) lower than with the old rule, because the 90% rule
  picks lower floors on the halves. Those floors also cost more: $18.3 against $15.5 per 1,000 organizations, and $18.7 against $9.9.
- 90% is a judgment call, made after seeing both projects. Any share from 85% to 93% gives 0.2 in both. The next taxonomy is
  its first real test.
- The rule doesn't look at cost. `floor_steps` and `full_run_costs` show it, and the project lead can still stop at a higher floor.
- The engine suggests the band picked on all organizations. One Earth's old script took the one picked on the most halves.

**The Tuning Report follows the choices (built 2026-12-27; Eric approved the layout on a mock-up).** A tuning run is a series of choices, and each one
can lead to the next. So the report has one section per choice, and a choice keeps its section and its number as it moves on:

| Part of a choice's section | Written when | What it shows |
| -- | -- | -- |
| Why we looked | The question comes up | The chart that raised it, and what we expected |
| What we found | A trial, a test or a measurement is done | One chart per trial or test: precision and recall of every option, the free ones included, and whether it meets the bar. The ranges, counts and costs are in the fold |
| Where it stands | Every time | Open, tried, tested, adopted or turned down; who decided, and when |

- **Nothing is replaced.** A result goes below the chart that led to it. That chart stays in the main part, even when the
  answer came out differently from what we expected.
- **One table lists every choice** with its two options, precision, recall, cost and status. It comes right after the method.
- **Every project starts with the same six decisions, in the same order** (2026-12-30): they are listed in
  [the steps of an improvement run](TAXONOMY_MAPPING_ENGINE.md#an-improvement-run-step-by-step). New ones are added at the end.
  *Not built yet: the report still uses its earlier list of questions.*
- **The numbers of each step are saved in the run's folder** (`tuning/`) when it is measured, by `tuning_measures.py`. A saved
  step is not measured again unless it is named in `again`, so the chart stays the same after the method has changed. If the
  settings name another band than the saved numbers, Report 2 stops and says what to measure again.
- **Only the words are typed**, in each project's `tuning_choices.py`: status, who decided and when, and notes.
- **To record a decision,** change that choice's words. To add a trial or a test of a check on another level, add one entry to
  `level_checks` and one to the choice's results.
- **Headings follow the numbers.** "No rule without it does as well" appears only when that is true.
- **It works before the mapping is finished,** once Jev has scored every text. Only the coverage of all organizations is left out.
- **Checked:** One Earth's page gives the mock-up's numbers. The one difference is the Sub-Pillar check's full-run cost, $137
  against $136, because the test's own prices are used. Drawdown's page gives 90.6% and 73.5% for its band.
- **What Drawdown's page shows:** a third of what a check could fix is 5 points of precision for Clusters and 7 for Sectors, above
  the rule's 3. November's trial there was on an earlier taxonomy and was never tested on other organizations.
- **Which levels get a check** has its own chart: at each level, what is right already, what a perfect check could fix, and what
  is out of its reach, for recall and for precision. The rule (Eric, 2026-12-27): try a check where a third of what it could fix is
  3 points or more; adopt it if it meets the bar, beats a free change of cutoff, and passes a test on other organizations.

### How an improvement run is tracked (2026-12-30, not built)

The steps and the six decisions are in [the plan](TAXONOMY_MAPPING_ENGINE.md#an-improvement-run-step-by-step). This replaces the
proposal of 2026-12-27, which put every choice through five steps (look, plan, try, test, decide).

**Two small tables per project.** They show what the last run used and what to try next. When a run ends, its tables are
the starting point of the next one.

| Table | One row for each | Columns |
| -- | -- | -- |
| Inputs and prompts | text, taxonomy, prompts | Version used; what changed since the run before; did it help; next |
| Decisions | the six decisions | Last run used; status; what it found; idea for the next run |

| Status | Means |
| -- | -- |
| Changed | A new setting in the last run |
| Kept, tested | Something else was tried, and this was kept |
| Kept for now | Still open. The project lead can leave it for the next run |

- **The reasons stay in `DECISIONS.md`,** with who decided and when. The tables hold one line each.
- **An old finding holds for the text, taxonomy and prompts it was tested on.** If those change, it is only a lead.

**What each change makes you redo**

| Change | New labels? | Run Jev again? | Run the checker again? |
| -- | -- | -- | -- |
| New text | Yes | Yes | Yes |
| New or edited taxonomy | Yes | For the entries that changed | Yes |
| New model or prompt | Only for the labeller | Only for Jev | If the checker changed, and for new pairs |
| 1. List the children | Yes | For the target level | Yes |
| 2. Checker cutoffs | No | No | Only for new pairs |
| 3. Lines of work | No | No | No |
| 4. Checker on the levels above | No | No | For those levels |
| 5 and 6. Children | For the children, if there are none | For new children | If it reads children |

After any change, measure the decisions below it again. That is free unless the checker must read new pairs. Reopen one only if the
new numbers would change it.

**The test**

- It is run once, on the whole new method, with organizations that no choice was made on. Changes that work one at a time may not
  work together.
- A failed test means the method isn't adopted. Trying again needs other organizations.
- **A fresh test is needed after every run that changed the method.** If nothing changed, the last numbers are carried forward with
  their date (Eric, 2026-12-27).
- *Example:* a check on One Earth's Sub-Pillars passed its trial and failed its test, so it was turned down.

**When to try a checker on the levels above** (decision 4): when a third of what a perfect check could fix is 3 points or more. This is
a rule of thumb from one trial (Eric, 2026-12-27).

**What would be built** (phase C step 5):

- The two tables, filled from the run record, the saved measurements and each project's `tuning_choices.py`.
- A page that shows the three prompts side by side, with who approved them and when. Drawdown's old `instructions.html` is a start.
- The check that listing the children doesn't narrow the models (decision 1).
- The six decisions as the Tuning Report's sections.

### Results and what is left

**A check on One Earth's Sub-Pillars: turned down after its test (Eric, 2026-12-27).** The method stays as it is: only Solutions
are checked. In the trial and the test, the checker read the Sub-Pillars that
Jev scored 0.25 up to 0.85, unless a matched Solution already brought them. Pillars and Solutions hardly changed.

| Sub-Pillars | Precision, now and with the check | Recall, now and with the check | Meets the bar |
| -- | -- | -- | -- |
| Trial, 500 working organizations ($5.60) | 90.7% to 95.5% | 84.6% to 85.0% | yes |
| Test, 400 December test organizations ($3.52) | 89.4% to 94.4% (+5.0; 95% range 3.1 to 7.0) | 85.8% to 83.0% (-2.8; -4.8 to -0.9) | no: recall may fall 1 at most |

- In the test it removed 76 matches, 33 of them right, and added 22, 14 of them right.
- Why recall held in the trial and not in the test is not known. The labeller version is not the reason: the checker said yes to 45%
  of the right pairs in the test with either version, and to 50% in the trial.
- The trial met the bar on all 20 random halves and the test still failed. Halves of the sample a method was chosen on don't replace a test.

**Left out of the engine:** a cutoff per group of entries (never worth it in either project), the second labeller, and three
measures that Report 2 doesn't show. The rule search is kept, though no rule without a checker met the bar in either project.

**Before Drawdown's next tuning:** its instructions for the deepest level call one answer `partly_definition`. The engine calls it
`partly_specific`, and stops if the instructions don't explain every answer.

**Still to do:**

- **The old labelling and rule-search scripts are still in oneearth**, with Report 0 and Report 2 (VIB-293, VIB-203, VIB-307).
- **The question wordings that were tried** are only in oneearth's git history, at commit `4b80edc` (`oe_jev.py`).
- **Re-scoring only changed entries** (Drawdown's `patch_scores`) is not in the engine. Until then, one changed question
  means asking its whole request again.

## Decisions (Eric, 2026-12-26)

1. **Layout and settings:** as above, starting from One Earth's code.
2. **Assessment in an update run (VIB-304):** the comparison with the previous run, with no new labelling and no spot
   check. The last precision and recall are carried forward with their date. Look again once a real update shows how much
   the numbers move.
3. **Deep-pass parents (VIB-303):** an update run keeps the project's choice. An improve-and-re-tune run compares the
   options, with numbers (phase C).
4. **One script for all the reports of a run,** not one each: they read the same run, so there is less to keep in step.
5. **Report 1 covers inputs only,** and can run before the mapping. Costs and match rates are in Report 3.
