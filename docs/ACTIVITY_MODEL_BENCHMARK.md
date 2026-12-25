# Open-weight models for activity extraction: benchmark notes

Can an open-weight model on Baseten replace `gpt-5.4-mini` (medium effort) for the website
activity extraction in `vdl_tools/shared_tools/activity_extraction`? This page records what
was measured, how the judges were built and why they changed, and what is still open. Work
from 2026-11-05 to 2026-11-17.

**Status (24 December 2026): the study is finished and its code has been removed** (VIB-301). The
rest of this page is the record as written in November. DeepSeek V4.1 Flash was chosen afterwards
for the v2 extraction (13 December 2026; `GENERAL_EXTRACTION_PROMPT_V2_DEEPSEEK` in `general.py`).

The code was `model_probe.py` (extractions), `model_judges.py` (judges) and `benchmark/` (reports
rebuilt from the cache), in `vdl_tools/shared_tools/activity_extraction`. To run it again, restore
those files from commit `fb33d2c` (in PR vibrant-data-labs/vdl-tools#273).

## Where it stands

DeepSeek V4.1 Flash is the only candidate still in the running. No decision has been taken.
Against the baseline, on 453 organizations (448 with judged activities):

- **It lists more, and more of it is wrong.** 4.56 activities per org against 3.28. Judged-wrong
  activities per org 0.65 against 0.34; orgs with at least one wrong activity 40.7% against
  26.8%. As a share of activities, 14.2% against 10.4% (per org +0.038 [+0.011, +0.064]).
- **It misses less, but by less than the pooled scores suggest.** The recall judge reports
  0.17 missed lines of work per org against 0.44 (fewer misses in 108 orgs, more in 19). About
  0.2 per org of that gain is confirmed twice: the line was also accepted by the precision
  judge. The pooled recall and F1 gains are mostly an artefact of building the reference from
  both models' own outputs (see "Recall: what the pooled scores do and don't show").
- **It is cheaper but much slower.** $9.74 against $17.48 per 1,000 orgs at list price, so
  about $195 against $350 for a 20,000-org pipeline run: at most about $155 saved per run,
  since unchanged orgs come from the cache. Median latency 35.6 s against 10.0 s, p90 84.9 s
  against 21.3 s; at 8 parallel calls a 20,000-org run takes about 25 hours against 7.
- **The evidence is thinner than it looks.** The judges are OpenAI models and the human check
  behind them is small (see "Limits").

What we learned points less at "swap or not" than at three things to fix first: the
extraction prompt (many of DeepSeek's extra items are minor or one-off), the evaluation
(judge word-level faults less, judge the taxonomy outcome more), and whether every field the
prompt asks for is needed. The plan is under "Next steps".

## Setup

- **Baseline:** `gpt-5.4-mini`, medium reasoning effort, through OpenAI. Its stored rows (prompt
  `5415e5d5…`, request hash `c05a0fb2…`) are never re-run. A timed re-run under its own hash
  gave same-time latency for the 300 sample.
- **Inputs:** each org gets exactly the text its baseline row received
  (`prompt_response.input_text`), so every model sees the same input.
  - **153 cohort:** the seed-42 cohort the colleagues' alignment judge had scored, mostly
    Candid nonprofits.
  - **300 sample** (`data_out/activity_extraction_probe/sample300.json`, seed 42, tracker schema
    `cft_v2_zein_2026_10_22`): 200 Crunchbase for-profits and 100 Candid nonprofits. It includes
    only orgs with a scraped website: description-only inputs ("URL: unknown", about 22% of
    those groups) were excluded on purpose.
- **Settings:** output cap 24,000 tokens. Each candidate runs at its Baseten default reasoning,
  except Nemotron, whose reasoning is off by default and was turned on.
- **Caching:** every call goes through the Postgres prompt cache. Probe keys are
  `probe_v1|<mode>|<org>`, and judge keys are `bench_v2_<run>|<org>`. The baseline keeps its
  `bench_v1_` verdicts, since its extraction never changes. No existing row is overwritten. A
  new judge version or setting gets a new prompt row or request hash, so it gets new rows.

## Models tried and why they were dropped

| Model (Baseten unless noted) | Outcome |
|---|---|
| DeepSeek V4 Pro | Ignores the requested JSON schema: no valid output in schema mode, and it fails the canary. Usable only with the schema pasted into the prompt. Dropped. |
| tencent/hy3 on DeepInfra, through Vercel | Every probe call failed. Dropped. |
| Vercel routes to the same Baseten weights | Same behaviour as calling Baseten directly. Baseten direct was used from then on. |
| GLM 5.3 (full) | Probed only, as a quality ceiling. It returned valid profiles but was slow (50 s median on 10 orgs). Not benchmarked. |
| DeepSeek V4 Flash 0731 | Stops reasoning at 4,096 tokens. Raising the cap works only through chat completions; the Responses endpoint ignores `reasoning.max_tokens`. Replaced by V4.1 Flash on 2026-11-12. |
| GLM 5.3 Flash | Highest recall, but the most errors (21.6% against the baseline's 10.2% on the 153). Dropped 2026-11-13. |
| Nemotron 3.5 Super VL | Turning reasoning on cut its errors from 21% to 14% and its over-splitting from 10.7% to 2.8%, but its recall stayed at the baseline's (0.50 missed lines per org). Dropped 2026-11-13. |
| **DeepSeek V4.1 Flash 1017** | Kept. Its evidence quotes are verbatim 99–100% of the time. |

Every model that passed honored the strict `json_schema` format, as the canary mode confirmed:
it uses invented key names that only enforced decoding can produce.

Reasoning controls on Baseten, verified by calls:

- **DeepSeek V4.1 Flash:** reasons up to 75% of `max_output_tokens` and ignores
  `reasoning.max_tokens`, so raise the output cap to give it more room.
- **GLM 5.3 Flash:** has no reasoning budget at all, and at effort max it can spend the whole
  output cap on reasoning.
- **Nemotron:** reasoning is off unless an effort is sent.

## Results

Quality rows: all 453 orgs. Latency and price rows: the 300 sample only, both models run at
the same time. The judges are precision v3.2 and recall v2.1 (`gpt-6-sol`), with alignment and
miss matching on `gpt-5.4-mini` medium. Intervals are per-org paired bootstrap 95% CIs
(DeepSeek − baseline); seven comparisons are reported, with no correction for that. The full
table by data source is in `data_out/activity_extraction_judges/two_model_summary.md`.

| | Baseline | DeepSeek V4.1 |
|---|---|---|
| Activities per org | 3.28 | 4.56 |
| Judged-wrong activities per org | 0.34 | 0.65 |
| Orgs with at least one wrong activity | 26.8% | 40.7% |
| Activity errors, share of activities | 10.4% | 14.2% |
| Missed lines of work per org | 0.44 | 0.17 |
| Pooled recall, low / central / high | 0.742 / 0.761 / 0.781 | 0.874 / 0.896 / 0.919 |
| Pooled F1, low / central / high | 0.812 / 0.823 / 0.835 | 0.866 / 0.877 / 0.888 |
| Latency, median / p90 (300 sample, 8 parallel calls) | 10.0 s / 21.3 s | 35.6 s / 84.9 s |
| List price per 1,000 orgs (300 sample) | $17.48 | $9.74 |

Terms:

- **Line of work:** one distinct program, product or service of the org, at the granularity the
  extraction prompt asks for. Several listed activities can be one line of work.
- **Pooled reference:** one shared list of lines of work per org, built by grouping both
  models' activities (pairwise alignment, then union-find). Recall is the share of that list a
  model covers.
- **Low / central / high:** how the recall judges' misses that match no listed activity are
  counted: all as real lines (low), half (central), none (high). The weight comes from the
  human review: 4 of 8 such misses looked real as first saved, 2 of 8 after the approved
  corrections.
- **Wrong activity:** a material error from the precision judge: not this org's concrete,
  current work, or a field fault that changes who is credited or how it would be classified.

Prices are list prices on the run dates: OpenAI from `MODEL_DATA`, Baseten from its live
catalog (DeepSeek V4.1 Flash $0.30 per million input tokens and $1.20 per million output
tokens). `latency_price` reads the costs saved in the probe's `probe_calls.csv` files, which
are kept for that reason. Re-running the probe would re-price the calls from that day's
catalog, so the costs would no longer be the run dates' prices.

**By data source:**

- **Crunchbase for-profits:** DeepSeek errs more (16.4% against 9.7%), and its F1 gain is
  small (+0.024, the interval includes 0).
- **Candid nonprofits:** the baseline misses 0.74 lines of work per org. DeepSeek's F1 gain is
  +0.048, with the interval's lower end near 0.

## Recall: what the pooled scores do and don't show

Two recall measures are used, and they answer different questions:

1. **Missed lines per org** (0.44 against 0.17). The recall judge reads the source and one
   model's list, and names uncovered lines of work. It is grounded in the source.
2. **Pooled recall and F1.** The reference is built from the two models' own activities, not
   from the source. A line only DeepSeek lists counts as one the baseline missed.

DeepSeek's extra output (663 items beyond a matching baseline item, against the baseline's 92):

| Kind of extra DeepSeek item | Count | Share |
|---|---|---|
| Finer split of a line both models list | 262 | 40% |
| New line, accepted, not reported as a baseline miss | 171 | 26% |
| New line, accepted, and reported as a baseline miss by the recall judge | 96 | 14% |
| New item judged wrong | 90 | 14% |
| New item accepted as a minor item | 44 | 7% |

The judge rates DeepSeek-only items mostly minor or secondary (31% minor, 53% secondary, 16%
core), against 4% minor on lines both models list. The gain is concentrated where DeepSeek's
list is longer:

| DeepSeek's list against the baseline's | Orgs | Misses, baseline → DeepSeek | Wrong, baseline → DeepSeek |
|---|---|---|---|
| Same or shorter | 175 | 36 → 21 | 59 → 59 |
| 1–2 longer | 179 | 75 → 27 | 52 → 127 |
| 3 or more longer | 94 | 89 → 30 | 42 → 104 |

Recomputing pooled recall with stricter references:

| Reference | Recall, baseline / DeepSeek | Per-org F1 diff |
|---|---|---|
| As above ("high") | 0.781 / 0.919 | +0.035 [+0.008, +0.063] |
| Single-model lines kept only if the other model's recall judge reported them | 0.872 / 0.925 | −0.005 [−0.033, +0.022] |
| Only lines both models list | 0.935 / 0.925 | −0.028 [−0.056, −0.001] |

So the supportable claim is fewer judge-reported misses, about 0.2 per org corroborated, not
an F1 gain. Two things remain untested: whether the 171 unconfirmed DeepSeek-only lines are
distinct work or slices the aligner failed to group (a sample of names shows both), and the
recall judge's own miss rate. It is not reliable: on the 69 lines neither model lists, the
two recall passes found 52 and 41, and agreed on 24.

The aligner (gpt-5.4-mini) also leaves 19.7% of DeepSeek's items ungrouped against 3.5% of the
baseline's, where two baseline runs leave about 6%. Every ungrouped accepted DeepSeek item
becomes a line only DeepSeek covers, so aligner error here favours DeepSeek.

## Results by field

Each extracted activity has seven text fields the precision judge checks, plus three ratings
the model gives itself. All 448 orgs with judged activities: 1,470 baseline activities and
2,040 DeepSeek activities. "Material" counts only issues the judge says change who is
credited, whether the work is concrete or current, or how it would be classified; "any"
adds immaterial ones. Intervals are per-org paired bootstrap 95% CIs (DeepSeek − baseline)
on the material share. Rebuild with `benchmark.error_analysis`, then read
`error_analysis/error_activities.csv`.

| Field | Baseline material (any) | DeepSeek material (any) | Per-org diff, material | Mapping input? |
|---|---|---|---|---|
| activity (name) | 0.1% (0.3%) | 0.8% (1.1%) | +0.009 [+0.003, +0.016] | yes |
| what_happens | 2.5% (7.8%) | 2.3% (12.1%) | −0.007 [−0.020, +0.006] | yes |
| **who_carries_it_out** | 3.1% (8.1%) | **4.7%** (13.6%) | **+0.016 [+0.001, +0.031]** | yes |
| aim | 0.3% (1.5%) | 0.8% (2.9%) | +0.004 [−0.000, +0.009] | yes |
| sector | 1.0% (1.0%) | 1.8% (1.8%) | +0.008 [−0.003, +0.019] | yes |
| **methods** | 2.2% (5.5%) | **2.8%** (11.4%) | **+0.013 [+0.003, +0.024]** | yes |
| geography | 2.4% (5.2%) | 2.5% (7.1%) | −0.004 [−0.019, +0.009] | no |

- **DeepSeek's extra field errors are in who_carries_it_out, methods and the activity name**;
  those three intervals exclude 0. Who carries out the work is the most common material issue
  for both models (45 baseline, 95 DeepSeek), and it is a field the taxonomy mapping reads.
- **What happens and geography err at the same rate for both.**
- **DeepSeek's fields carry many more immaterial issues** (what_happens 12.1% against 7.8%,
  methods 11.4% against 5.5%). It writes longer, more specific fields, and the extra detail
  is often inferred rather than stated, but mostly harmlessly.
- **Whole-activity errors are also higher for DeepSeek:** not an activity 1.1% against 0.6%,
  unsupported 2.3% against 1.2%. The judge's over-splitting flag (should_merge) is the same,
  about 3% each, but the aligner finds DeepSeek splitting a shared line more finely on 188
  lines against 32 the other way.
- **On lines both models list once,** errors are 9.2% against 11.3% (68 against 92 discordant
  pairs, exact p = 0.07). Most of DeepSeek's extra errors come from items only it lists (22%
  wrong) and from its finer splits.

The model's own ratings, against the judge's blind ratings:

| Rating | Baseline | DeepSeek | Notes |
|---|---|---|---|
| Prominence (core / secondary / minor) | 81.6% agree | 84.9% agree | Both rate lower than the judge more often than higher (14.2% and 11.6% lower); almost never off by two steps. Used by the Drawdown roll-up. |
| Recurrence, material mismatch (past against running) | 0.4% | 0.7% | Any mismatch 5.6% and 6.9%, mostly ongoing against recurring. DeepSeek labels more items past (2.2% against 0.7%) and one-off (3.0% against 0.5%). Not used by the mapping. |
| Certainty: error rate at high / medium / low | 9.5% / 20.9% / (1 item) | 11.5% / 23.4% / 36.5% | Lower certainty goes with more errors for both. DeepSeek uses medium and low far more (19% of its activities against 8%). Dropping DeepSeek's 63 low-certainty items would remove 23 errors and 40 good activities, moving its error share only from 14.2% to 13.5%. |

The org-level fields were not judged. DeepSeek agrees with the baseline that the website is the
organization's own on 448 of 453 orgs, and on the coverage rating for 70%. Where they differ,
DeepSeek almost always rates coverage one step lower (127 orgs; 7 the other way). Its
evidence quotes are verbatim 99% of the time.

## How the judges were built, and why they changed

The final results use precision v3.2 and recall v2.1. Every version's verdicts are still in the
cache; reading them back needs the response models in `model_judges.py`, from the commit named at
the top. The reports from earlier versions were deleted because they were superseded. The reasons
for each change:

| Version | What changed, and why |
|---|---|
| Precision v1 (the colleagues' original) | Checked only name, what happens and who. Its duplicate rule split on location, which the extraction prompt says is no reason to split. Still read for one thing: its stored inputs hold the 153 cohort's descriptions on record. |
| Precision v2 (2026-11-09) | Showed every field and applied the prompt's own granularity rule. Counted any unsupported field as an error. In the human review (see "Limits"), the human flagged 3 of 22 activities where v2 flagged 17, so v2's error rates (43–54% for the open models) were mostly cosmetic noise. |
| Precision v3 / v3.1 (2026-11-10) | Copied the summarization benchmark's judge: each faulty field gets a support level (inferred or fabricated) and an impact (material or none). Only material issues count, and severity is computed in code, not asked as a number. A work check comes first: is this concrete work, current, and done by this organization? Goals are taken at face value; only mission language that names no work is excluded. Agreement with the held-out human answers rose from 6 of 18 (v2) to 14 of 18. |
| Precision v3.2 (2026-11-12) | v3.1 plus a blind recurrence rating, compared in code with the model's own. Only past against ongoing or recurring counts as a mismatch; one-off against past is minor. The prompt text is otherwise unchanged, and a test enforces that. |
| Recall v1 | Over-reported: menu labels and link titles taken as evidence, communications and perks taken as work, and an audience or site difference taken as a reason to split. |
| Recall v2.1 | Excludes those, and names the nearest listed activity and how the miss differs. |
| Pooled reference | Each model had been scored against its own reference. Now one shared list of lines of work per org is built from the pairwise alignments, using union-find. The recall judges' misses are then matched to it. The range is reported because the human review found 4 of 8 such misses real as first saved, and 2 of 8 after the approved corrections. |

Judge noise is real: re-judging with one rule changed flipped 4 of 60 items between material
and not. Treat small differences in agreement as noise.

## Limits

- **The judges are not independent of the baseline.** Precision and recall run on `gpt-6-sol`,
  an OpenAI model, and alignment and miss matching run on `gpt-5.4-mini`, the baseline itself.
  No sign of bias towards the baseline was found: on lines both models list once the error
  rates are close, should_merge is not counted as an error, and the hand-read found doubtful
  flags at the same rate for both (7 and 8 of 20). The one demonstrated bias, from alignment,
  favours DeepSeek. But self-preference has not been tested; a non-OpenAI judge has not been
  tried.
- **The human check is small.** 80 items were drawn, 20 per model, across four models. 35 have
  a human answer on disk (22 precision, 13 recall), and 20 of those were edited after the
  judge's verdict was shown. Seven are baseline items; none are DeepSeek V4.1 (the 8 DeepSeek
  items are V4 Flash). All recall items were judge-reported misses, so the judges' miss rate
  was never measured.
- **The hand-read in "Failure modes" was one unblinded reader, an AI assistant.** Treat its
  categories and shares as hypotheses for the human check, not results.
- **Description-only inputs are untested.** Orgs with no scraped website ("URL: unknown",
  about 22% of the groups sampled) were excluded.
- **Not covered for production:** rate limits on Baseten, pinning the model version (the
  Baseten slug can change weights), and truncated answers at the 24,000-token cap.

## Failure modes (read by hand, 2026-11-16)

From 80 errors and 40 misses read in full by one unblinded reader, an AI assistant (see
"Limits"); 15 of the 40 random-draw errors were tagged judge-questionable. The second round was a plain random draw of 20
errors and 10 misses per model. The item-by-item tags are in
`data_out/activity_extraction_judges/failure_dossier/reading_notes.md`.

| Error category | Random draw, baseline / DeepSeek (of 20 each) |
|---|---|
| Wrong doer: credit for what the org promotes, sponsors, links to, or a partner or customer does; sometimes a role given to customers or partners that the source doesn't give them | 9 / 7 |
| Borrowed detail: a place or claim from another product, page, office, the org's history or outside news | 7 / 5 |
| Sector stretched from clients or uses | 1 / 2 |
| Invented detail | 0 / 2 |
| No concrete work behind it (tagline, headline, appeal, marketing claim) | 0 / 2 |
| Ended work shown as current | 1 / 1 |
| Past work the model itself labelled past | 1 / 1 |
| A feature of a listed activity, listed on its own | 1 / 0 |
| *Judge questionable: the flag looks cosmetic or doubtful* | *7 / 8* |

- **who_carries_it_out is the main failure for both models.** It is also one of the six fields
  the taxonomy mapping scores (activity, what happens, who carries it out, aim, sector,
  methods). Geography, evidence and certainty are not scored.
- **Some errors don't affect the taxonomy.** Geography-only errors and past work the model
  labelled past are two of them. The mapping contract deliberately keeps and scores past
  activities, so the judge's "past is unsupported" rule disagrees with how the pipeline uses
  them. Without those two kinds, error rates are 7.9% (baseline) and 11.2% (DeepSeek).
- **Many of DeepSeek's reported misses may not be missed program work (hypothesis).** In the
  random draw alone, 1 of 10 of DeepSeek's sampled misses looked like a real distinct line of
  work, against 5 of 10 of the baseline's. The rest were fundraising, content marketing,
  internal support or mission-only lines. The evidence for misses often sits off the program
  pages: staff bios, social posts, grant announcements.

## Next steps

The word-level judges answer "is each field supported?", which is not the decision. The plan
below moves the evaluation to the taxonomy outcome, uses it to decide what the prompt should
ask for, and only then changes the prompt. Steps 2–3 need no new extraction: they run on the
outputs already in the cache.

1. **Find the current taxonomy mapping.** The algorithm has changed since the
   `ztawilvdl/activity-jev` branch and may now live in another repository. Confirm which
   version is current, where it lives, which model it uses, and what one run over the 448 orgs
   costs.
2. **Evaluate at the taxonomy level.** Map both models' existing outputs and compare categories
   per org. Also map the baseline's second run on the 153 cohort, so the mapping's own noise is
   known before any difference is read as a model difference.
3. **Test what the prompt should ask for, on the same outputs:**
   - **Core-only:** drop items rated minor or one-off and map again. If categories don't move,
     those items are noise, and a prompt that leaves them out would cut errors for both models.
   - **Fields:** drop one field at a time (who_carries_it_out and methods first, where
     DeepSeek errs most) and map again. A field whose removal changes no category may not be
     needed. Geography is not read by the mapping at all.
4. **Human check where it matters.** Only orgs whose categories differ between the models, or
   change in step 3. Reviewers see the source and the categories, blind to model, and say which
   categories are right. Two labellers, with the rule for "good enough" written
   down before looking. This is also the independent check the judges never had.
5. **Decide the prompt policies:** past work (the mapping keeps it; the judge counts it as an
   error), fundraising, membership administration and credit for partners' work (proposed in
   `prompt_adjustments.md`, not decided), the core-only focus and the fields to keep, from
   step 3.
6. **Change the prompt and re-extract both models**, the baseline too, then evaluate the same
   way as step 2.
7. **Before any swap:** test description-only inputs, plan for the slower runs (about 25 h
   against 7 h per 20,000 orgs at 8 parallel calls), and check Baseten rate limits, model
   version pinning and truncation.

If the word-level judges are kept, two cheap checks would settle the open doubts about them:
re-run the same v3.2 and v2.1 prompts with a non-OpenAI judge on about 150 orgs (roughly 600
calls, an unverified estimate of $25–40), and have a reader blind to both outputs list the
lines of work for about 60 orgs, to measure recall against the source rather than a pooled
reference (about 8–10 hours).

## How to run

Restore the code first, from the commit named at the top.

- **Credentials:** an OpenAI key for the baseline and the judges, and a Baseten key
  (`BASETEN_API_KEY`, or `api_key` under `[baseten]` in the config).
- **Postgres:** read access to the prompt cache (`prompt` and `prompt_response`) for the
  rebuilds; write access for new calls.
- **Commands:** `model_probe.py --dry-run` counts the calls a run would make without making
  them. `benchmark/__init__.py` lists the rebuild commands in order; all are free except
  `pooled_misses --run` on new data.
- **The extraction prompt** is read from the cache's `prompt` table (`PROMPT_ID` in
  `model_probe.py`), so the benchmark always uses the prompt the baseline rows were made with.
  A prompt change means a new prompt row and a new baseline run.

## What is kept on disk, and what can be rebuilt

Everything the reports use is in the Postgres cache: every extraction, judge verdict,
alignment, miss match, wall-clock latency (saved in the response metadata) and token count.
Every CSV and report under `data_out/activity_extraction_judges/` can be rebuilt at no cost
with the commands in `benchmark/__init__.py`, once the code is restored. A rebuild on 2026-11-17 reproduced the saved
files exactly, apart from bootstrap intervals, which moved by up to 0.003 until the row order
was made fixed.

These exist only on disk (gitignored `data_out/`) and must be kept:

- `activity_extraction_judges/review/human/`, `human_overrides.json`, `key.json`, `items.json`
  and `rubric.md`: the human review (80 items drawn, 35 answered, 2026-11-09/10). The key says which
  blind item came from which model and judge version, and without it the answers can't be
  scored. The overrides are the human's own corrections, approved 2026-11-10; the review
  page's shared store holds the answers as first saved.
- `activity_extraction_judges/review/claude_labels/` and `failure_dossier/reading_notes.md`:
  labels and tags written by hand.
- `activity_extraction_probe/sample300.json`: the 300 sample. The tracker schema it was drawn
  from can change.
- `activity_extraction_judges/prompt_adjustments.md`: the pending prompt changes.
- `activity_extraction_probe/sample300_deepseek/`, `sample300_baseline/` and `cohort153_v2/`:
  the probe runs behind the current results. Their `probe_calls.csv` files hold the costs at
  the run dates' prices.

Everything else from earlier rounds was deleted on 2026-11-17 because it was superseded:

- **Reports:** the first probes, the 16k-cap cohort run, the v2, v3.1 and four-model v3.2 judge
  reports, and the run logs. The probe and judge rows behind them are still in the cache.
- **Helper scripts:** the calibration scripts (`review/calibrate_v3*.py`, `compare.py`), the
  review-page builder, and the scripts for the candidate-vs-candidate alignment and the GLM
  rerun. Their results are summarised above, and their judge calls are still in the cache.
  Re-running them would mean rewriting them.
- **Reasoning-budget test** (`reasoning_budget_test.json`): 20 direct Baseten calls that never
  went through the cache, so it can't be rebuilt without paying for the calls again. Its
  findings are the reasoning controls listed under "Models tried and why they were dropped".
