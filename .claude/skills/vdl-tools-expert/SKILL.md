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

### 5. LLM calls route through a DB-backed prompt/response cache
Scraping, summarization, relevance models, and taxonomy mapping all cache in SQL
keyed on (text, prompt, model). Re-running with unchanged inputs issues **no API
calls** — so full pipeline re-runs are cheap replays. Corollary: **changing how the
input text is derived invalidates the cache** for every row; keep text-derivation
formulas identical when refactoring (e.g. `choose_longer_text` for taxonomy mapping).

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
