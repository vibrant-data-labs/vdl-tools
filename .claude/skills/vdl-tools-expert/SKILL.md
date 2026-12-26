---
name: vdl-tools-expert
description: Expertise for vdl-tools, VDL's shared internal Python package (editable install at /Users/ericberlow/VDL/vdl-tools, imported as `vdl_tools` in every VDL project repo). Covers the shared conventions all project repos rely on — paths.ini/config.ini resolution via project_config (CWD-relative, read at import time), parquet_cache artifacts with lineage footers, the centralized Crunchbase funding-type vocabulary (cb_funding_types raw slugs vs display names), funding calculations (VENTURE_BACKED_ROUNDS vs raised_from_venture_rounds), DB-backed LLM prompt/response caching, and where the major pipelines live (scrape_enrich, taxonomy_mapping, org_type_classifier, climate_landscape, netzero_insights). USE THIS PROACTIVELY in ANY VDL repo whenever code imports vdl_tools, whenever you're about to write a helper that might already exist here (path config, Google Sheets, NetZero API, network build/layout/clustering, LLM calls with caching, py2mappr), or whenever you're editing vdl-tools itself (changes here affect every project). Read BEFORE reimplementing anything or modifying shared pipeline logic.
---

# vdl-tools — Shared Toolkit Expert

`vdl-tools` is VDL's shared internal package: the single place for reusable pipelines
and utilities across the team and across project repos. It is an **editable install**
at `/Users/ericberlow/VDL/vdl-tools`, wired into the Python 3.12 env
(`~/.pyenv/versions/3.12.11/envs/python-3-12`) via a `.pth` file — edits take effect
immediately in every repo, no reinstall.

**Prime directive: check here before writing a local helper.** The most common
reinvented wheels: paths.ini parsing, Google Sheets access, NetZero Insights API
calls, network build/layout/Leiden clustering (`tag2network`), LLM calls with
caching, and `py2mappr` map publishing. If vdl-tools has a near-miss that would need
a small change, **flag it** rather than silently forking a local copy.

## Keeping this skill accurate

If a function, path, constant, or behavior described here no longer matches the code,
fix this file in the same turn and mention it in the end-of-turn summary. Unsure if
it's drift? Leave a `TODO(skill-audit):` note. This skill is young — **add sections
as gotchas surface** in project work (that's how it grows).

## Hot-list of shared conventions and gotchas

### 1. Path config: always `project_config`, never hand-rolled
Every VDL repo keeps a `paths.ini` (and optional `config.ini`) at the repo root.
Read them ONLY via `vdl_tools.shared_tools.project_config`:

- `get_paths()` → `[paths]` section as a dict of absolute `Path`s, with `{key}`
  substitution between entries
- `get_s3_paths()` → `[s3_paths]` section (S3 URIs, usually versioned via a
  `s3_project_version` key)
- `get_project_config()` → `config.ini`

**These resolve relative to the current working directory** — which is why every
runnable script needs the plain-script bootstrap (`os.chdir(project_root)` +
`sys.path.insert`) BEFORE any `vdl_tools` import: parts of vdl_tools read config at
import time, so import order matters.

### 2. Parquet artifacts carry lineage — check it before trusting an artifact
`vdl_tools.shared_tools.parquet_cache` is the artifact I/O layer:

- `read_dataframe(uri)` / `write_dataframe(df, uri, lineage={...})` — S3 parquet
  with a lineage footer (source, created_at, row_count, plus whatever the writer adds)
- `get_lineage(uri)` — read the footer without loading the frame

**Artifacts are point-in-time snapshots.** Adding a column in code does not add it to
artifacts already on S3 — a "missing" column usually means the artifact predates the
change, not that something drops it. Before debugging a "dropped" column, check
`get_lineage(uri)['created_at']` against when the column was introduced. Backfill
scripts that patch an artifact should extend its lineage with a `backfill` block
(see climate-landscape's `backfill_venture_backed.py` for the pattern).

### 3. Crunchbase funding-type vocabulary is centralized in `cb_funding_types`
`vdl_tools.shared_tools.cb_funding_types` is the single source of truth for round
types (introduced in #190). Two vocabularies:

- **Raw slugs** (`series_a`, `grant`, …) in `FUNDING_TYPES_RAW_COL`
  (`'Funding Types Raw'`) — what classifiers and set logic operate on
- **Display names** in `'Funding Types'` — assigned only via `to_display`;
  `as_raw` maps back

Helpers in `cb_funding_calculations` normalize via `as_raw` first, so they accept
either column. `unknown_slugs()` warns when Crunchbase introduces a round type the
vocabulary doesn't know — heed that warning, don't suppress it.

### 4. Two different "venture" definitions — don't conflate them
- `cb_funding_calculations.VENTURE_BACKED_ROUNDS` → the **narrow** set used by
  `climate_landscape.venture_backed_flag.add_venture_backed_flag` (seed…series_j,
  angel, pre-seed, convertible note, corporate round, product crowdfunding; plus a
  grant-only + For-Profit rule). It is an explicit, test-pinned list - NOT derived from
  `DISCLOSED_STAGES_ORDERED` - and deliberately excludes `secondary_market` (mostly
  PE / infrastructure stake sales in Crunchbase). Change it only on purpose, with the test.
  The for-profit test reads `org_type_col` (default `'OrgType Prediction'`, so with the
  default it runs AFTER the org-type classifier); labels are normalized, so raw
  `company_type` ('for_profit') and display names ('For Profit') both work, and it raises
  if `for_profit_label` matches nothing in the column.
- `raised_from_venture_rounds` → **broader** (also counts private equity and
  post-IPO) and is used only to infer org type.
- **The mapping pool's for-profit test reads a different org-type column.**
  `climate_landscape.mapping_dataset.filter_entities` (the shared pool every mapping uses)
  tests Crunchbase's raw `'Org Type'`, while the venture flag and the tracker read the
  enrichment's `'OrgType Prediction'`. October 2026 pull: 70 orgs are For Profit in the
  first and Non Profit in the second, so the pool drops them (inactive or not venture
  backed) though the tracker shows them as non-profits; 5 with `'Org Type'` = 'No Data'
  stay in though the classifier calls them for-profits. Eric (2026-12-20): the filter
  should read `'OrgType Prediction'`. TODO(skill-audit): change it after the
  `eric/activity-extraction-v2` branch merges (pool would become 16,933, +70 / -5), then
  remove this note.
- **The grant-only rule makes misclassified public bodies "venture-backed".** A for-profit
  funded only by grants counts as venture-backed, and "OrgType Prediction" often calls
  grant-funded public bodies and non-profits For Profit when Crunchbase has no type (11 of 18
  such cases read by hand, 2026-12-20). October 2026: 862 US grant-only "venture-backed"
  orgs ($12.9B); about 1 in 5 of a random 30 aren't companies, and by funding most of the
  largest aren't (Climate United $7.0B, hydrogen hubs, NJ Transit, electric co-ops). Don't
  read `venture_backed` as "has venture investors" without excluding
  `venture_backed_reason == 'grant-only + for-profit'` or checking those rows. Details:
  oneearth jev/solutions/DECISIONS.md, "The org-type classifier, checked by hand".

### 5. LLM calls route through a DB-backed prompt/response cache
Scraping, summarization, relevance models, and taxonomy mapping all cache in SQL
keyed on (text, prompt, model). Re-running with unchanged inputs issues **no API
calls** — so full pipeline re-runs are cheap replays. Corollary: **changing how the
input text is derived invalidates the cache** for every row; keep text-derivation
formulas identical when refactoring (e.g. `choose_longer_text` for taxonomy mapping).

**A failed call is cached as a failure and is not retried on re-runs** (found
2026-12-17 in the One Earth checker run, when the gateway credit ran out). Each
failure is stored as an error row (`num_errors`). `bulk_get_cache_or_run` re-requests
an item only while its error count is below `max_errors`, and the default is 1. So
after one failure, a re-run skips the item, and it is simply missing from the result
dict, with no exception raised. The One Earth restart made only 201 of 7,558 missing
calls for this reason. Before re-running after an outage (rate limit, credit, network),
pass a higher `max_errors` or retry in the caller, then check that every input id
came back. A database timeout during a save is different: those calls stored no row,
so they are re-requested. Activity extraction (`run_extraction_prompt`) passes
`max_errors=3` since the VIB-301 cleanup (December 2026), so its reruns retry a failed
organization until it has failed 3 times.

**Reusing a `given_id` with a different text replaces the stored answer** (found 2026-12-25).
Looking up an answer does check the text (`text_id`, a hash of it), so a changed text never gets
an old answer. But a row is saved under `prompt_id`, `given_id`, `model_name` and `request_hash`
only, so the new text's answer overwrites the old one. One Earth's `subterm_low` checker test
(2026-12-18) used the full run's ids (`C::<text id>`) with a different list of Solutions, and
replaced all 477 full-run answers they had in common. The run's `checks.parquet` still has them,
but a cache-only rebuild would pay to ask again and could get different answers. So give every
test its own id prefix (as `subterm_q` does with `CQ::`), and read a run's stored files before the
cache when rebuilding it.

**For a new paid step, use `taxonomy_mapping/engine/paid_steps.py`** (`run_paid_step`, December 2026)
instead of writing the quote and cap again. It quotes only unanswered requests, checks the real cost
against the cap between batches, counts what earlier tries spent, and lists calls with no answer. Give
each run its own folder, because the spending record in it counts toward the cap.

**The cache keeps one answer per (prompt, `given_id`, model, options), so a second text under the same id
replaces the first answer** (confirmed 2026-12-26). The December activity extraction sent some organizations
their website and then their description under the same uid: none of the 52 website answers is left, and a
re-run would pay for them again. When one organization gets two texts under one prompt, give the second its own
id (the mapping engine uses `<uid>#description`).

For the website text an extraction reads, use `activity_extraction/website_text.py` (`stored_website_texts`):
stored pages plus the shared overlay, no scraping, the same text the December extraction used.
`extraction.load_website_texts` scrapes what is missing and ignores the overlay, so its text differs.

Activity extraction is a sharp case (2026-12-12). Any edit to an extraction prompt's
text or schema re-extracts every organization, and the new activity wording no longer
matches existing Jev scores, labels or checker answers. That is why
`GENERAL_EXTRACTION_PROMPT_V2` sits beside v1 instead of replacing it (a test pins v1's
hash). Likewise, the fields written into the Jev text (`STATE_FIELDS` in
`taxonomy_mapping/activity_jev/activities.py`; drawdown and oneearth keep their own
copies) are part of every `cache_id`. Adding, removing or relabelling one re-scores
every activity. v2 extractions use `STATE_FIELDS_V2` (`subject` in place of `sector`,
plus `who_it_serves` and `geography`, last, in that order).

v2's `subject` is not a stable exact string, and `specificity` flips on borderline rows
(2026-12-12, two v2 runs on the 153-organization seed-42 cohort, frozen inputs, 430
activities the alignment judge paired one to one). The same activity got the identical
subject in only 53% of pairs; 87% shared at least one word ("geothermal power
generation" / "geothermal generation", "e-scooters" / "electric scooters"). Specificity
agreed in 85% (kappa about 0.72). The flips were the same subject rated both ways:
"habitat restoration", "food waste". So group subjects by meaning (embeddings or an LLM
grouping pass), never by exact string, when looking for missing taxonomy entries. Read
specificity as a rate over many activities, not as a per-row verdict.

Open-weight extraction (`GENERAL_EXTRACTION_PROMPT_V2_DEEPSEEK`: `ExtractionPrompt`
gained `api_backend` and `max_output_tokens`, and `InstructorPRC` passes the backend
through). On Baseten the output cap includes reasoning tokens. In the 18-organization
trial (2026-12-12), DeepSeek V4.1 Flash used up to 16,478 output tokens on one
organization, so a cap of a few thousand would silently cut profiles short. Keep 24,000.
DeepSeek lists about 40% more activities than gpt-5.4-mini on the same text (80 against
56 here; 4.56 against 3.28 per organization in docs/ACTIVITY_MODEL_BENCHMARK.md). So
activity counts, per-activity funding shares and "share of activities" figures are not
comparable across the two models.

### 6. Editing vdl-tools affects every project repo
This package is imported by all VDL repos (climate-landscape,
elemental-catalytic-capital, oneearth, …). Before changing shared behavior, grep the
sibling repos under `/Users/ericberlow/VDL/` for callers. Project repos reference
vdl-tools changes by PR number in their commit messages (e.g. "vdl-tools #191") —
keep doing that so data artifacts can be traced to the code that made them.

"No callers" has to mean no callers in any project repo, not only in vdl-tools. #271 removed
`display_name.site_texts` as unused; ed_tracker's cleaning step called it in two places and
could no longer be imported. Functions kept for a project say so in their docstring.

### 7. Publishing a static page to a `*.vibrantdatalabs.org` address
Full comparison and the proposal for one unified publisher: `docs/PUBLISHING_SITES.md`.

**Default: `vdl_tools.marimo_publish`** (#181), as in philanthropic-prospects' `publish_search.py`:
`credentials` → `domain --hostname` (finds the `*.vibrantdatalabs.org` cert) → `provision` (CloudFormation:
private bucket, CloudFront, basic-auth login) → `deploy --src site/ --apply` (no-cache headers + invalidation).
Needs `AWS_DEFAULT_REGION=us-east-1`. Eric adds the CNAME in Cloudflare by hand, **DNS-only**. It is always
password-protected; there is no public mode.

**Older public path: `py2mappr.publish`** (public S3 website bucket → CloudFront → **proxied** Cloudflare
CNAME), used by climate-health-taxonomy and climate-finance-data-infrastructure on 2026-11-18.
`publisher.s3(bucket)` uploads fine. Traps:

- **`cloudfront_worker` crashes** (`KeyError: 'Items'`) because the account has distributions
  with no custom domain; it also sets `redirect-to-https`, which **loops behind Cloudflare's
  proxy** — use `allow-all`. Create the distribution with boto3 directly instead.
  TODO(skill-audit): fix upstream in `py2mappr/publish/cloudfront_worker.py`.
- **`config.ini [aws] acm_certificate` is the `*.openmappr.org` cert**, not vibrantdatalabs.
  Look the cert up in ACM (us-east-1) by `DomainName == "*.vibrantdatalabs.org"`.
- **`config.ini [cloudflare] api_key` is invalid** (401 as of 2026-11-18). No current site relies
  on it — every CNAME has been added by hand in the Cloudflare dashboard.
- `s3_worker` maps content types by extension and raises `KeyError` for anything not in its
  small table (html, json, png, jpg, gif, svg, sh) — e.g. `.css`, `.js`, `.ico`, `.webp`.
- CloudFront TTL is ~2–4 min, so re-uploads show up without an invalidation.

### 8. The Giving Tuesday pull drops every grant-giver unless you set a share
`scrape_enrich.givingtuesday.query_process_givingtuesday_data` (used by ed_tracker,
civic-future-atlas, affordable-housing and oceans) defaults to `granter_min_grant_share=0`,
which removes every search hit that gave at least one grant to another hit. Measured on the
LFT pull, 2026-12-08: that is 17% of hits (13,710 of 80,767), and 47% of those give under
10% of their spending as grants. Khan Academy was removed for one $140K grant.

- Pass a share (ed_tracker uses 0.30) to remove a granter only when its grants to
  organizations (990 Part IX line 1) are at least that share of functional expenses
  (line 25), pooled over the filing years. Needs givingtuesday-datamart 0.2.2+.
- `None` removes no one. The argument replaced the `remove_granter_eins` flag in
  December 2026: `True` is now `0`, `False` is now `None`.
- The default stays "remove every granter" so the other projects' pulls do not change
  under them; each should choose a share on purpose.
- `on_granters_removed` hands back the removed hits with their figures. Persist it: without
  it a removed granter is indistinguishable from an org the search never found.
- `force_include_eins` are exempt from the rule.
- The output's `grant_YYYY` / `total_grants_amount` are grants *received*;
  `grants_paid_to_orgs` / `grants_paid_share` are grants *paid out*.

## Where things live (top-level map)

| Area | Module |
|---|---|
| Path / project config | `shared_tools/project_config.py` |
| S3 parquet artifacts + lineage | `shared_tools/parquet_cache.py` |
| Crunchbase round-type vocabulary | `shared_tools/cb_funding_types.py` |
| Funding-derived classifications (org type, stage, grant/loan flags) | `shared_tools/cb_funding_calculations.py` |
| Crunchbase / Candid / LinkedIn prep + combine | `scrape_enrich/prepare_crunchbase.py`, `prepare_candid.py`, `combine_crunchbase_candid_linkedin.py` |
| Climate-landscape enrichment pipeline + venture_backed | `shared_tools/climate_landscape/` |
| One Earth / Drawdown hierarchical taxonomy mapping | `shared_tools/taxonomy_mapping/` |
| Org-type classifier | `shared_tools/org_type_classifier/` |
| NetZero Insights processing (ECC project) | `scrape_enrich/netzero_insights/` — see the `elemental-catalytic-capital-expert` skill |
| Keyword tagging from text | `scrape_enrich/tags_from_text.py` |
| Per-org attribute overrides from a checked-in patch JSON | `shared_tools/org_patches.py` (`apply_org_patches`, #208) |
| Common pandas/text utilities | `shared_tools/common_functions.py` |

Per-project depth belongs in each repo's own project skill
(`.claude/skills/<project>-expert/`); this skill stays at the shared-conventions level.
