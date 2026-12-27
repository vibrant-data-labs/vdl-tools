# Taxonomy mapping engine: design note (VIB-290)

Drafted 2026-12-25; layout and settings approved by Eric on 2026-12-26. Built so far:
`paid_steps.py` (step 1 of the build order, VIB-295); `settings.py`, `taxonomy.py` and `inputs.py` (step 2,
VIB-291); `match_rules.py` and `export.py` (step 3, VIB-292); `jev_scoring.py` (VIB-291) and
`band_checker.py` (VIB-292), step 4; `run_mapping.py`, `run_record.py` and `extraction.py`
(step 5, VIB-296). No project uses
them yet. The run steps and build phases are in [TAXONOMY_MAPPING_ENGINE.md](TAXONOMY_MAPPING_ENGINE.md). This note says which code becomes
shared, what each taxonomy sets, what a run records, and what was checked first.

## Summary

- **Start from One Earth's code**, not Drawdown's. One Earth already keeps its level names and
  most of its settings in one file.
- **One plain settings object per taxonomy**, passed to every function. No class hierarchy.
- **An update run reads the previous run's stored answers first**, then the shared cache, and only
  then makes a paid call. The cache alone isn't enough (see "What was checked").
- **The four decisions** Eric made on this note are at the end.

## What was checked (2026-12-25, no paid calls)

Today's One Earth code was run against the stored run, writing only to a temporary folder.

| Check | Result |
| -- | -- |
| Taxonomy and question set rebuilt from the workbook | Same 112 entries, 657 Sub-Terms and questions |
| Inputs rebuilt from the pool and the extraction | Same 16,868 organizations and 87,355 texts, in the same order |
| Export rebuilt from stored scores and checker answers | All 9 data files identical (61,527 paths); `run.json` differs only in date and run time |
| Jev full pass, 1,000 random texts looked up in the cache | 1,000 found; 112,000 scores, 0 differ |
| Jev deep pass, 1,000 texts under one Solution | 1,000 found; 20,000 scores, 0 differ |
| Checker, 1,000 random texts looked up | 991 found, **9 missing** |

So the phase A target is reachable: the code to port still gives the published result. The full
cache was not looked up, only these samples.

**Why the checker answers are missing.** The cache looks up an answer by prompt, `given_id` (the id
the calling code chooses), model, request options and a hash of the text, so a changed text never
gets an old answer. But it stores only one answer per prompt, `given_id`, model and request options.
The `subterm_low` test of 18 December used the full run's ids with a different list of Solutions, so
its answers replaced the full run's. All 477 texts the two have in common are gone from the cache;
none of 3,000 other texts are. The answers are still in the run's `checks.parquet`. A rebuild from
the cache alone would ask those 477 again (quoted at $3.18; they cost $3.43 the first time) and could
get different answers.

## Module layout

A new folder, `vdl_tools/shared_tools/taxonomy_mapping/engine/`, with flat modules:

| Module | Holds | Comes from (One Earth) | Issue |
| -- | -- | -- | -- |
| `settings.py` | `MappingSettings`, the settings object | `settings.py` | VIB-290 |
| `paid_steps.py` | Quote, cap, retry and spending record | repeated in every paid script | VIB-295 |
| `taxonomy.py` | Load and check the levels; build the questions | `oe_jev.py` | VIB-291 |
| `inputs.py` | Organizations and their texts | `oe_jev.build_inputs` | VIB-291 |
| `jev_scoring.py` | Full pass and deep pass | `oe_jev.py`, `score_step1.py`, `score_step2.py` | VIB-291 |
| `match_rules.py` | Score matrix, plain cutoff rule, three-zone rule | `rule_search.py`, `tuning_report.py` | VIB-292 |
| `band_checker.py` | Build, send and read the checker's calls | `band_checker.py` (the `full` stage) | VIB-292 |
| `export.py` | Paths, stopped lines, funding split, dashboard files | `export_full.py` | VIB-292 |
| `extraction.py` | Extract new organizations' lines of work (paid) | Drawdown `extract_activities_v2.py` | VIB-296 |
| `run_mapping.py` | The entry point | new | VIB-296 |
| `run_record.py` | The run record, and reading an earlier run | new | VIB-296 |
| `reports/` | Page style, Reports 1, 3 and 4, the comparison | the report scripts | VIB-294, VIB-286 |

`match_rules.py` is new as a file, not as logic. Today the export imports its match rule from the
tuning report, so an update run can't work without the tuning code. Phase C's tuning code will import
from `match_rules.py` instead.

The checker also borrows prices, the usage reader and answer rules from `core_labeller.py`. Prices and
the usage reader move to `paid_steps.py`. The answer rules stay in the project, as text.

**What stays in each project:** its settings, its instruction texts (word for word, by version), its
decision log, its hand-made report lists, and short scripts that open in PyCharm and run with ▶.

**What is deleted:** the October engine, once VIB-291 and VIB-292 land (decided in VIB-288).
`STATE_FIELDS_V2`, `build_activity_subjects` and `one_earth/questions.py` are kept.

## Settings per taxonomy

| Group | Settings | One Earth | Drawdown |
| -- | -- | -- | -- |
| Names | project, taxonomy name, owner | One Earth | Drawdown |
| Levels | names, workbook sheets, deepest level | Pillar, Sub-Pillar, Solution; Sub-Term | Sector, Cluster, Solution; Activity |
| Taxonomy version | workbook, entry id prefixes, exclusions, not-recommended flag | `p`, `ps` | its own prefixes |
| Questions | wording, version, request groups | 1 request per text | 3 requests per text |
| Children in the parent's question | per level: left out, examples or complete list; one value each for Jev, labeller and checker | Jev: left out. Checker and test labels: examples | left out in all three |
| Jev passes | deep-pass parents (the full pass always covers the three levels) | parents Jev scored 0.1 or more | matched parents only |
| Checker | model, effort, version, instructions, band, headings above the text | `oc1e`, 0.2 up to 0.85 | `c3`, 0.2 up to 0.9 |
| Match rule | plain cutoffs, deep-level cutoff | 0.7, 0.5, 0.6; 0.8 | the same |
| Export | count per text, stopped-line cutoff, file names, extra columns, "(other)" labels | 1 each; 0.2 | 1 each; 0.2; adds three Solution columns |
| Reports | label runs, runs to compare, hand-made lists, page links | its own | its own |
| Spending | approved cap per paid step, with the date | its own | its own |

`MappingSettings` holds every group except reports so far; those are added in step 6. An approved cap is passed
to each paid step, not kept in the settings. Drawdown's three extra Solution columns wait for phase B. The
workbook's path is passed to the loader, not kept in the settings. The children choice covers one level
today: the deepest entries in the question of the level above. "Complete list" is accepted as a choice, but
its wording for Jev isn't written, so building those questions stops with a message.

Two things this table shows:

- **One Earth's Jev and checker don't use the same choice for children today.** VIB-305 says they
  must. The setting therefore holds one value per model, so the 16 December run can be recorded as
  it was. New runs stop if the three differ, unless the settings say it is intended.
- **The deep pass already differs.** One Earth scored Sub-Terms under every Solution at 0.1 or more,
  not only matched ones. The export still uses only those under matched Solutions, so the wider
  scores don't bring any parent back yet (VIB-303).

## Run kinds

| Step | Update | Improve and re-tune | First run |
| -- | -- | -- | -- |
| Inputs, Report 1 | yes | yes | yes |
| Tune (review, score samples, label, choose the rule, test) | no | yes | yes |
| Map (full pass, checker, deep pass, export) | yes | yes | yes |
| Assess (Report 3 with the comparison, Report 4) | yes, with earlier precision and recall carried forward | yes | yes, without a previous run |

Phase A builds the update run only. The other two stop with a clear message until phase C.

The entry point takes the organizations as a table instead of loading the pool itself. That matters
soon: a planned fix to the pool's for-profit test would change it from 16,868 to about 16,933
organizations. With the table as an input, the 16 December rebuild keeps using its stored list.

## Where an update run gets each answer

1. **The previous run's stored files**, when the text, the questions or instructions, and the listed
   entries are all the same.
2. **The shared cache.**
3. **A paid call**, inside the approved cap.

The run prints how many came from each. A rebuild can also be told to make no calls, and then it
stops and lists what is missing. Any test that asks a different question about the same text must use
its own text ids, so it can't replace a run's answers.

## Run record

Each run writes to its own folder, never into an earlier run's. Its `run.json` holds:

- run name, run kind, date, and the **previous run's folder**;
- workbook name and a fingerprint of the questions;
- extraction run, number of organizations and texts;
- checker model, version, band and a fingerprint of its instructions;
- the choice for children in the parent's question, for each model;
- match rule, stopped-line cutoff and deep-level cutoff;
- the label runs behind the precision and recall shown;
- per paid step: quote, cap, amount spent (earlier tries included), and answers from stored files,
  cache and new calls;
- failed calls, and entries the checker left out;
- where each of the run's tables is.

`run.json` is written last, so a folder without one is an unfinished run. The method part holds everything that
can change a result. An update run compares it with the previous run's and stops, naming what differs.

The 16 December run had no such record. `record_earlier_run` wrote one beside its files, marked as added later
(step 7). It stops if the settings don't give the stored questions, or the pairs the checker read.

## Quote and cap

One helper for every paid step (VIB-295):

1. Count what is already answered, and quote only the rest.
2. Print the quote. **Under $1, earlier tries included, the step runs without approval, with a cap of $1** (Eric,
   2026-12-26). Otherwise stop there unless `--run` is given. A cap of 0 keeps a small step from running.
3. Stop if the quote plus what earlier tries spent is above the approved cap.
4. Make the calls in batches, retrying failed ones up to 3 times over reruns. Stop before a batch that
   would take the real cost past the cap, or after a batch where no call was answered (an outage).
5. List what still failed, and write the record, `paid_<step>.json`, in the run's folder.

**Failed calls and left-out entries are counted apart.** The 16 December run has 9 pairs with no
checker answer. All 9 calls succeeded, but the checker skipped one of the listed Solutions, so a rerun
finds the stored answer and never fills the gap. The export's advice to "re-run once it is finished"
can't work for these. Phase A keeps them as not matched, to rebuild exactly.

## Build order for phase A

Each step ends with a check against the stored 16 December run.

| Step | Issue | Check |
| -- | -- | -- |
| 1. Quote-and-cap helper | VIB-295 | Tests: stops at the cap, counts earlier spending |
| 2. Settings, taxonomy, inputs | VIB-291 | Same questions, organizations and texts |
| 3. Match rule and export | VIB-292 | All 9 export files identical |
| 4. Jev passes and checker | VIB-291, VIB-292 | Every stored score and answer found, no calls |
| 5. Entry point and run record | VIB-296 | An update run with no new organizations gives the same export |
| 6. Reports 1, 3, 4 and the comparison | VIB-294, VIB-286 | Same text and numbers |
| 7. One Earth switches over, its copies are deleted | VIB-297 | Everything above, run from oneearth |

The export comes before the paid steps because it needs no calls and proves the most.

**Known for phase B.** Drawdown's export will not match in one column if it uses One Earth's version.
Where a text stops at a Cluster, Drawdown's `prob` can hold the score of a Solution that was not kept;
One Earth's holds the Cluster's own score. Measured on 2026-12-26 against Drawdown's stored 14 December
export: all 36,566 paths and their funding fractions match the engine's, and `prob` differs on 1,250 of
them, all stopping at a Cluster. Drawdown's "Why this match?" text is also worded differently (seen in the
code), so its evidence file will differ too. VIB-306 asks for an exact match, so both need a decision then.

**Step 2, checked 2026-12-26 (no paid calls).** The engine's nodes, Sub-Terms, question set, organizations
and texts equal the stored 16 December files exactly: values, types and order. With Drawdown's settings,
its 27 November workbook gives the same 170 entries, 1,516 Activities and 3 question sets as Drawdown's own
code. Drawdown's organizations and texts were not tried; it still builds them its own way (phase B).

**Step 3, checked 2026-12-26 (no paid calls).** Built from the stored scores and checker answers, all 9 of
One Earth's export files are identical to the stored ones, including the text of every explanation.
`build_export` also returns the rule and the counts for `run.json`; the counts match the stored ones. The run's
name, date, workbook and the number of checker calls are added in step 5, with the run record. Step 6 has to
read the number of answered calls from there: One Earth's Report 3 script reads it from the export's `run.json`.

**Step 4, checked 2026-12-26 (no paid calls).** Every stored score and answer of the 16 December run is found
again, from a read-only session in which any call would have stopped the check:

| Step | Requests | Found in the cache | Compared with the stored files |
| -- | -- | -- | -- |
| Full pass | 87,355 | all | 9,783,760 scores, 0 differ |
| Deep pass | 418,844 | all | 3,517,740 scores, 0 differ |
| Checker | 58,709 | 58,232; the other 477 come from the run's stored answers | 176,592 pairs, 0 differ (the 9 known ones have no answer) |

- The checker's instructions and all 58,709 requests are the same, word for word, as One Earth's own code makes.
- The export built from these scores and answers gives the same 9 files.
- With the previous run's files as the source, nothing is looked up in the cache.
- Drawdown's `c3` instructions, and the wording of 2,034 of its 40,662 requests, also match its own code.

What moved differently, or not at all:

- **No trial run for the quote.** One Earth measured Jev's tokens on 5 texts first (`pick_trial_units`). The
  engine estimates them with a formula fitted on One Earth's 506,199 stored requests. On Drawdown's requests it
  is 12% (full pass) and 7% (deep pass) too high.
- **Re-scoring only changed entries** (Drawdown's `patch_scores`) is not in the engine yet. An update run keeps
  its taxonomy, so it belongs with phase C. Until then, one changed question means asking its whole request again.
- **Batch files are gone.** The cache already keeps the answers of an interrupted run.

For step 5: `full_pass`, `deep_pass` and `run_checker` each return the requests with no answer. The entry point
has to stop on a text with no full-pass scores, because the match rule reads a missing score as 0. The 16 December
run kept no fingerprint of its checker requests, so its added run record needs them built from its stored files.

**Step 5, checked 2026-12-26 (no paid calls).** `run_mapping` was run on One Earth's current pool, extraction and
workbook, starting from the 16 December run, with any call set to stop the check:

| Run | Answers came from | Export |
| -- | -- | -- |
| No new organizations | the previous run's files only | all 9 files identical |
| 600 organizations taken out of the previous run, so they count as new (3,237 texts) | the cache for those: 3,237 full-pass, 2,180 checker and 15,834 deep-pass requests | all 9 files identical |
| 2,000 of the 16,868 organizations | the previous run's files only | the 7 files listed by organization have the same rows as the stored ones |
| The same 2,000, starting from the first run's folder instead | that folder's files only | the same |

For taxonomies whose deep pass covers matched parents only, the parents come from the match rule before stopped
lines are moved down. On Drawdown's stored run that gives exactly the 24,631 requests it made.

- **A real paid update has not been run.** The call path is covered by the helper's tests only.
- **For step 6:** the reports read `run.json` in the run's folder, not in `export/`. The number of checker calls is
  in `steps.checker.answers_from`, and the export's counts are under `export`.

### The activity extraction in an update run

`run_mapping` starts from the previous run's extraction, or the one it is given. It reads only organizations that are
in neither the previous run nor that extraction, and saves the combined extraction in the run's folder, for the next
run to start from.

- **Which text:** the website's stored text; the description if there is none. A website that gives no lines of
  work, or shows another organization, is replaced by the description.
- **Website text** is built by `shared_tools/activity_extraction/website_text.py`, from the page cache and the
  overlay of recovered pages. It is One Earth's code, moved and shortened: same text for all 599 websites compared.
- **It doesn't scrape.** New organizations' websites must be scraped first; the run prints how many have no stored
  text. Those are read from their description, or not at all.
- **Organizations of the previous run are not read again**, even if their website has changed since.
- **It stops** if the starting extraction used another prompt or model, or lacks organizations that had lines of
  work in the previous run.
- **The second text has its own id in the cache.** Drawdown's script used the same id for both, so the description's
  answer replaced the website's: none of the 52 first answers of its December run is left there. The run's stored
  files have them.
- **One difference from December.** Any stored website text is read first. In December, 28 of 600 organizations
  were read from their description though they have website text now. Why was not checked case by case. Such an
  organization costs a second call only if its website gives nothing usable.

Checked 2026-12-26, no paid calls. 568 organizations were taken out of both the December run and its extraction.
The engine built their texts and found all 568 answers in the cache. The combined extraction has the same 16,888
and 74,603 rows as December's, equal in every column but the run's own ids, and all 9 export files are identical.
The quote is 11% above the real cost on 1,500 answers it was not fitted on.

## Step 6: Reports 1, 3 and 4 (built 2026-12-26)

**The split.** The calculations, charts and page sections become shared. One Earth keeps its lists, links and any
sentence about its own history. The scripts already read level names and most project names from settings, so most
of the text can move as it is.

### What was checked first (no paid calls)

One Earth's own scripts were run again, writing to a temporary folder:

| Page | Compared with the stored 16 December page |
| -- | -- |
| Report 1 | Same, except the "Back to the progress page" link, which the stored page doesn't have |
| Report 3 | Same |
| Report 4, and its list of organizations to find better text for | Same |
| Progress page | Same |

So a line-for-line check is possible. Report 1 is checked without that link. Reports 3 and 4 also print their own
run time and the name of the script that wrote them, so those two parts of the last line are left out of the check.

A run made by the engine has every table and column these reports read. Three things have to come from elsewhere:

- **The test sample's labels.** `label_runs` in `run.json` gives, for the `test` sample, the labels' folder
  (`labels_folder`) and the run they were measured on (`measured_on`). An update run copies it.
- **What the checker cost in all** ($349.83). The engine records what each run spent, which is $0 in an update run
  that finds every answer. The 16 December run's costs were added to its record in step 7.
- **The topics** Report 4 groups subjects into. These come from a small paid step (below).

The separate test-sample export isn't needed. Its 1,618 rows are the full export's rows for the same 400
organizations.

### What is shared and what stays

| Part | Shared, in `engine/reports/` | Stays with One Earth |
| -- | -- | -- |
| All pages | Page style, charts with hover text, large numbers and bars, the "not final" notice | The progress page's address |
| Report 1 | Where the text comes from, how to get better text, doubtful websites | Nothing |
| Report 3, where the mapping stands | Precision and recall with ranges, depth, taxonomy reach, how often each text source matches, accuracy by Pillar and by kind of text, reasons for mistakes, limits, costs | Which label runs and which earlier checker run to read; who paid for the extraction |
| Report 3, what the checker adds | All of it | Nothing |
| Report 3, compared with the dashboard | Measures, charts, and the counts of dropped names | Where the dashboard's mapping is read from, how it was made, its renamed entries, and the notes on Cross-Cutting and the May definitions |
| Report 4 | Specific work with no Solution, overlaps, why work stops short, Solutions scored too low, too-narrow definitions, organizations to find better text for | Questions for the taxonomy's owner, hand-written notes, label colors of the Pillars, what the mapping and its organizations are called |
| Topics for Report 4 | Grouping, naming, quote | The approved cap |
| Progress page | The eight stages, diagram and cards | `stages.csv`, `decisions.csv`, report addresses, extra links, opening note |

**Cutoffs stay the same for everyone.** Both projects set 15 numbers for Report 4, and 14 are equal; so are Report 3's
three. They stay as constants at the top of the shared module. The other one is how many Sub-Pillars or Clusters a
chart shows (One Earth 15, Drawdown 12); it becomes a setting. So do One Earth's two rules that leave out work
another Solution already covers, which Drawdown's report doesn't have.

**One list per run instead of four.** Today each report has its own list of runs, repeating the folder, checker
version and label run. Those now come from `run.json`. One Earth keeps one plain dictionary per run, for what a
person writes. Only what holds for every run of a taxonomy goes into `MappingSettings`: the label colors, the
chart's length and the two Report 4 rules.

**Not in step 6:** Reports 0 and 2 (VIB-307, phase C); Drawdown's own parts, such as labels pooled from two runs and
its page of model instructions (VIB-306, phase B); the review of what the reports should say (VIB-284, phase B).

### Modules

| Module | Holds | From |
| -- | -- | -- |
| `reports/page_style.py` | Style, charts as SVG, hover text, the large numbers and bars Reports 1, 3 and 4 share | `page_style.py`; the numbers and bars are new |
| `reports/measures.py` | Test-sample labels, precision and recall with ranges, depth, reach | `quality_report.py`, `rule_search.py` |
| `reports/error_groups.py` | Why mistakes happen | `error_groups.py` |
| `reports/inputs_report.py` | Report 1 | `inputs_report.py` |
| `reports/text_sources.py` | What text each organization is mapped from (Reports 1 and 3), and how often each kind matches (Report 3) | `inputs_report.py` |
| `reports/quality_report.py` | Report 3 | `quality_report.py` |
| `reports/quality_headline.py` | The top of Report 3: large numbers, accuracy, coverage, main reasons for mistakes | new (6f) |
| `reports/quality_charts.py` | The charts of Report 3's folded sections | `quality_report.py` |
| `reports/comparison.py` | Reading a run; the comparisons with the previous run and with an earlier mapping | the dashboard section of `quality_report.py`; the first is new |
| `reports/improvement_report.py`, `reports/improvement_charts.py` | Report 4: its numbers and the detail that opens on click | `improvement_report.py` |
| `reports/improvement_headline.py` | The top of Report 4: large numbers and one row of bars per finding | new (6g) |
| `reports/stopped_work.py` | Texts that stop above the checked level, for Report 4 and the topics | `improvement_report.py` |
| `reports/subject_topics.py` | Topics (paid) | `subject_topics.py` |
| `reports/progress_page.py` | Progress page | `overview_page.py` |

The match rule isn't copied: the reports use `match_rules.py`. The `main` functions of Report 3 (about 900 lines) and
Report 4 (about 770) are cut into one function per section, without changing a measure. Each project keeps a short
script per report that opens in PyCharm and runs with ▶.

### Order of work and results

All parts were built on 2026-12-26 with no paid calls, and compared with One Earth's stored 16 December pages.

| Part | Result |
| -- | -- |
| 6a. Page style and Report 1 | Same page, except the parts changed on purpose (below) |
| 6b. Measures, error groups and Report 3, with the dashboard comparison | Same numbers and text; chart coordinates equal to four decimals |
| 6c. The comparison with the previous run (VIB-286) | A run with no new organizations shows no change. The 2,000-organization run lists the other 14,868 as missing from its data. A run with 600 new ones counts them apart. A made-up run with 40 organizations renamed and 300 path rows removed shows 640 new, 40 missing and 101 changed |
| 6d. Topics and Report 4 | Same page from the stored topics, and an identical list of 574 organizations |
| 6e. Progress page | Same page |
| 6f. Report 3's simpler layout | Same numbers as the approved mock-up; the page no longer matches the stored one, by design (see below) |
| 6g. Report 4's simpler layout | Same numbers as the approved mock-up, except one count corrected (see below) |
| 6h. Report 1's simpler layout | Same numbers and the same list of 3,572 organizations as the approved mock-up (see below) |
| 6i. Report 1 covers inputs only | Same numbers, now split between Reports 1 and 3; same list of 3,572 organizations, without its match column |

**Changed on purpose.** Every page starts with a standard first line and says which vdl-tools module wrote it, without the
run time. The costs come from `run.json`. Report 4 no longer names the mapping ("first mapping") or its
organizations ("in the shared pool"), and prints "Solutions'" where the stored page shows a piece of code
(`{CHECKED}s'`).

**The topics differ each time they are made.** The grouping draws random numbers, and One Earth's script doesn't fix
them. Made again from the same embeddings, only 11 to 48 of the 37 to 73 groups of each of the four largest
Sub-Pillars came out the same. The engine now fixes the random numbers, so a re-run finds the same groups and pays for no name twice. The
stored topics can't be made again exactly. Treat a topic's organization count as approximate.

**In an update run**, Report 3 shows the last test's precision and recall with their date, computed from the run
they were measured on. Coverage, depth and reach are this run's. "What the checker adds" is replaced by the comparison
with the previous run, which covers all organizations: matched, depth and reach by count and by funding. New
organizations, and those missing from this data, are counted apart.

**The dashboard comparison needs a fixed copy.** It reads the pool table that climate-landscape's `paths.ini` points to
today. If that changes, the 16 December page may no longer rebuild. Save the four One Earth columns with the run
first. The staging-against-live check (`drawdown/jev/dashboard_snapshot.py`, also VIB-286) is a separate small tool
and can follow 6c.

**The topics step costs about a cent.** The 16 December one cost at most $0.0082 ($0.0017 for embeddings, $0.0065 for
naming). The naming calls fit the quote-and-cap helper; the embeddings use another cache, so they are only quoted.
An update run makes the topics at its end, without approval while they cost under $1. If they would cost more, the
finished run stands, and Report 4 counts subjects as written until the topics are approved. Their cost is in
`paid_subject_topics.json` and `subject_topics/run.json`, not yet in Report 3's cost table.

### Sentences that were wrong on the pages

One Earth's scripts wrote these whatever the data said. The engine's reports don't:

- **Report 4** said "Jev step 2 has not been run", but it ran on 19 December. It now says that Sub-Terms are not covered.
- **Report 1** said "No paid step has run". Report 3 now gives each step's cost from `run.json`.

### Report 3's layout (6f, approved by Eric 2026-12-26)

The top of the page: a title that says what the report is ("Mapping Quality Report"), four large numbers, accuracy at each level, coverage by number and
by funding, the three main reasons for mistakes with their fixes, and what to know before quoting the numbers.
Everything else opens on click. The top uses whole numbers; the folded parts keep a decimal.

The words follow the data. "Higher" and "lower" appear only when the 95% range of the change, measured on the same
organizations, excludes zero.

| Run | Compared with |
| -- | -- |
| First mapping, with an earlier one to compare | The earlier mapping, by date |
| First mapping, nothing earlier | Nothing; the large numbers show their 95% range |
| Update run | The previous run; accuracy is carried forward, with the test's date |

**Left out**, because the page already said it elsewhere: the second accuracy and coverage charts, the change against the
dashboard as its own chart, how specific the matches are on the test sample, the checker's effect by Pillar, the list
of organizations whose Solutions the checker changed, and how each model judged the whole text behind a mistake.

A project that compares with an earlier mapping gives its date and one sentence on the text each mapping read, besides
what `comparison.compare_with_earlier` already asked for.

### Report 4's layout (6g, approved by Eric 2026-12-26)

The top of the page: a title that says what the report is (Eric's choice), five
large numbers, two sections for the taxonomy's owner (specific work with no Solution; Solutions that overlap), two for
VDL (why some work matches a Sub-Pillar but no Solution; Solutions that Jev scores too low), and what to know before
acting. Everything else opens on click.

- **Sub-Pillars are ranked by share, not size.** Each is measured against its own organizations, so a small one gets the
  same chance as a large one. One with fewer than 100 organizations gets a warning.
- **It doesn't say a Solution is missing.** In the 28 tested cases of specific work with no Solution, none truly lacked
  one. More often the mapping missed a Solution that fits, the text was too vague, or a definition was too narrow.
- **Overlap counts from half** (Eric agreed, 2026-12-26). A pair is listed at the top when at least half of the smaller Solution's texts also match
  the larger one (10 pairs). The first version used 60% (1 pair).
- **One count was corrected while building.** The mock-up took the organizations with specific work out of those with no
  Solution in a Sub-Pillar. About half of them do reach a Solution there with other work, so the pale bars were too
  short (Ocean Conservation 20%; correct is 32%). The dark bars, their order and the large numbers were right.
- **One list to find better text for.** It joins the two earlier lists: every stop too vague (955 organizations), or every
  line of work vague to both models (574). Together 1,277, all without a Solution. Two columns say which rule applies.

**Left out:** the ranked table of all suggestions, since the sections now say who should do what; the counts of core
work and of area-only text; and the merging of similar topics, with the file that only it used (`topic_vectors.parquet`).

### Report 1's layout (6h, approved by Eric 2026-12-26)

The top of the page: a title that says what the report is, four large numbers, where each organization's text comes
from, how to get better text, and what to know before acting. Everything else opens on click.

- **The source of the text matters** (this part is now in Report 3). In One Earth's 16 December run, 80% of organizations mapped from their
  own website match a Solution, against 43% of those mapped from a short description. The heading says so only when a
  run's numbers do. Nobody has tested whether adding a website raises an organization's chance, and the page says that.
- **Fixes are ranked by number of organizations.** By funding, one organization (Tesla, $50.1B of $58.5B) set the order.
- **One wrong sentence is corrected.** The page said 586 organizations with an "unclear" website keep their website text.
  Only 28 do; the others are mapped from their description, and 500 have no website on file. The page now lists the 28.
- **One list to work from:** `text_to_fix.csv`, every organization without lines of work from its own website, with its fix.

**Inputs only (6i, Eric's choice 2026-12-26).** The first version showed the run's cost and how often each kind of text
matches, so it needed a finished mapping, although the plan puts Report 1 first. Both are now in Report 3. Report 1 reads
only the organizations and their texts, which the engine saves before any mapping step. When a step waits for approval,
Report 1 can already show which texts to fix. If every step costs under $1, the run doesn't wait, so Report 1 comes after.
`text_to_fix.csv` no longer says whether an organization matches a Solution.

**Left out:** the chart and table of text sources by funding, the "biggest single fix" sentence, and the taxonomy version.

The large numbers, color keys and bars that Reports 1, 3 and 4 share are in `reports/page_style.py`.

### Ideas for simpler reports (for VIB-284; Reports 1, 3 and 4 are done, the rest isn't decided)

- **Every page:** start with one headline and three or four large numbers, in the same place. Move the word list to
  one shared page.
- **Progress page:** fold the longer decision tables.

### Confirmed (Eric, 2026-12-26)

1. The split in the table above, with one list per run.
2. Rebuild exactly first, and correct the two sentences afterwards.
3. In an update run, the comparison with the previous run replaces "What the checker adds".

## Step 7: One Earth switches over (built 2026-12-26)

One Earth maps and reports with the engine, and has no second copy of that code. No paid calls were made.

**Results**

| Check, after the 11 files were deleted | Result |
| -- | -- |
| Taxonomy (three workbooks), questions, checker instructions | Same |
| An update run with no new organizations, every paid step switched off | All answers from the stored files; all 9 export files identical |
| Reports 1 and 3, and the lists of Reports 1 and 4 | Same files as the current artifacts |
| Report 4 | Same, except its new title and the Pillar label colors, which that earlier copy didn't have |
| Reports 0 and 2 | Report 0 the same, both versions. Report 2 differs in its run time and in one sentence that named a deleted script |
| Rule search, both labellers' quotes, and the taxonomy review's files | Same |
| The 16 December run's folder | Four files added; the other 326 unchanged |

The labelling scripts' paid calls were not tried. The progress page's artifact links to the new reports.

### What was checked before building

- **Eight scripts have to stay for now.** They make the labels, choose the rule and write Reports 0 and 2. The engine
  gets that code in phase C (VIB-293, VIB-203, VIB-307). All eight use `oe_jev.py`, and some also use
  `band_checker.py`, `score_step1.py` or `score_step2.py`. Those files are to be deleted, and VIB-297 doesn't say what
  happens to the scripts that need them.
- **What they need is small:** reading the taxonomy, the project's paths, the stored scores and checker answers, and
  folder names.
- **The engine reads the taxonomy the same way,** also for the older 29 August workbook that Report 0 compares with
  (137 entries and 657 Sub-Terms, all equal).
- **Reports 0 and 2 can be compared line by line.** Rebuilt today with One Earth's own code, both Report 0 pages are
  the same as the stored ones. Report 2 differs only in its printed run time.

### What happens to each file in `oneearth/jev/solutions/`

| Files | What happens |
| -- | -- |
| `oe_jev.py`, `build_inputs.py`, `score_step1.py`, `score_step2.py`, `band_checker.py`, `export_full.py`, `inputs_report.py`, `quality_report.py`, `improvement_report.py`, `subject_topics.py`, `overview_page.py` (11 files, about 6,400 lines) | Deleted; the engine does this work |
| `settings.py` | Rewritten: One Earth's `MappingSettings`, plus the few names the tuning scripts use, and the paths |
| `checker_oc1e.txt` | New: the checker's instructions, word for word. Today they are put together from pieces of two scripts |
| `update_run.py` | New: an update run. Opens in PyCharm and runs with ▶ |
| `build_reports.py` | New: Reports 1, 3 and 4 and the progress page of one run, with One Earth's own words and links |
| `tuning_files.py` | New and short: finds the stored scores and answers, for the tuning scripts only |
| `core_labeller.py`, `sub_term_labeller.py`, `rule_search.py`, `tuning_report.py`, `labeller_rules_page.py`, and the three `taxonomy_review_*.py` | Stay until phase C; only what they import changes |
| `error_groups.py`, `page_style.py` | Stay until phase C, for Reports 0 and 2 only. The engine's versions differ |
| `DECISIONS.md`, `progress/`, `reports/` | Stay |

**One script for the reports, not one each** (Eric, 2026-12-26). The design first said a short script per report. All
four pages read the same run, so one script is less to keep in step. A list at its top says which pages to build, because
Report 1 can be built before the mapping is finished.

**Some tuning code leaves the working copy before phase C.** `band_checker.py` also holds the tests that chose the
checker's band, and `oe_jev.py` the question wordings that were tried. Phase C will need both. They stay in oneearth's
git history (commit `4b80edc`); the README says so. VIB-293 should too.

### Order of work

| Part | What | Check |
| -- | -- | -- |
| 7a | Settings and checker instructions | Same questions, and the same instructions word for word, as One Earth's own code gives |
| 7b | Complete the 16 December run's folder. Adds four files and changes none: the run record with its costs, the questions, the checker's requests, and a fixed copy of the dashboard's earlier mapping | `record_earlier_run` stops if the settings don't fit the run; costs are $49.20, $349.83 and $19.42 |
| 7c | `update_run.py` and `build_reports.py` | An update run on the stored 16,868 organizations, with every paid step switched off, gives all 9 export files identical. Reports 1, 3 and 4 have the same numbers and lists as their current artifacts |
| 7d | Tuning scripts use the engine and `tuning_files.py` | Reports 0 and 2 the same as stored, except the run time. The labelling scripts still load and find their stored answers |
| 7e | Delete the 11 files, then repeat the checks of 7c and 7d | Nothing in the repo still mentions a deleted file, except the decision log |
| 7f | README rewritten to match; an entry in `DECISIONS.md`; progress page links to the new Reports 1, 3 and 4 | Pages opened and looked at |

If a check in 7e fails, the files come back from git. The comparisons themselves stay in a temporary folder.

### Choices made

- **The run's date is 20 December.** That is the date in its export, made after Sub-Terms were added on 19 December.
  "16 December" is the date of the workbook, and of the report folder.
- **Old report pages:** the new Reports 1, 3 and 4 replace the stored files in `reports/2026-12-16/`; git keeps the old
  ones. The old artifacts are left as they are. They are private, so no one else has a link to them.
- **Order of merging:** the vdl-tools branch first. Until it is on main, One Earth's new scripts work only on a computer
  with that branch.

### Not in this step

- **A real update with new organizations.** It would be the first paid run through the engine, with its own approval.
- **The other `jev/` folders** (`orgs`, `activities`, `nature`) and `activity_extraction/`. They are separate code.
- **A backup of the run folder** (255 MB). The decision log mentions only the dashboard files being copied to S3. The
  scores, labels and checker answers are in a folder git ignores, on one computer, and the next update run starts from
  them. Worth doing separately.

## Decisions (Eric, 2026-12-26)

1. **Layout and settings:** approved as above, starting from One Earth's code.
2. **Assessment in an update run (VIB-304).** Comparison with the previous run only: no new
   labelling and no spot check. The last test-sample precision and recall are carried forward and
   labelled with their date. Whether a spot check is worth adding can be looked at again once one
   real update shows how much the numbers move.
3. **Deep-pass parents (VIB-303).** An update run keeps the project's current choice, stored as a
   setting. An improve-and-re-tune run compares the options, with numbers, and may change it. So
   phase A only needs the setting; the comparison is built in phase C.
4. **Branch.** `eric/taxonomy-mapping-engine-design`, started from main after PR
   vibrant-data-labs/vdl-tools#273 merged on 26 December, so it has the `STATE_FIELDS_V2` the engine
   needs. Two questions for Zein are still open in VIB-301; they don't block this work.
