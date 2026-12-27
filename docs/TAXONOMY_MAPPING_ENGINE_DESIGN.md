# Taxonomy mapping engine: design note (VIB-290)

How the shared engine in `vdl_tools/shared_tools/taxonomy_mapping/engine/` is built, and why. The steps of one
run and the build phases are in [TAXONOMY_MAPPING_ENGINE.md](TAXONOMY_MAPPING_ENGINE.md).

**Status (2026-12-26).** Phase A is built: One Earth maps and reports with the engine and has no second copy of that
code. No paid call has been made through the engine yet. Drawdown still uses its own scripts (phase B). The longer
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
| `export.py` | Paths, stopped lines, funding split, dashboard files |
| `run_mapping.py` | The entry point |
| `run_record.py` | The run record, and reading an earlier run |

In `reports/`:

| Module | Holds |
| -- | -- |
| `page_style.py` | Style, charts as SVG, hover text, and the large numbers and bars at the top of each report |
| `inputs_report.py` | Report 1 |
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

- **The labelling, rule-search, Report 0 and Report 2 scripts are still in oneearth** (VIB-293, VIB-203, VIB-307).
- **Some tuning code is only in oneearth's git history**, at commit `4b80edc`: the tests that chose the checker's band
  (`band_checker.py`) and the question wordings that were tried (`oe_jev.py`).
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
