# Which LLM for which pipeline task

Dec 16, 2026 · Zein. Repo copy of the Claude Doc [Which LLM for which pipeline task](https://claude.ai/artifact/CHC6oMUq6Xx56ox2VcwrTE). Update this file when a new model comparison lands.

## Short answer

No single model fits every step. Pick by what the task needs the model to do: copy and tidy text, read and judge a page, or write a summary that must not invent facts. Prices are Vercel AI Gateway list prices, input / output per million tokens.

| Task | Use (Vercel AI Gateway list prices, input / output per million tokens) | Why | Evidence |
| --- | --- | --- | --- |
| Display names, website stays on the org's own domain (~93.5% of orgs) | `openai/gpt-oss-120b`, low reasoning ($0.10 / $0.50) | A tidy-the-name task; cheapest model that does it. About $0.00024 per org. | Default in `display_name.py`; used on LFT |
| Who owns a website that redirects to another domain (D18, ~6.5% of orgs) | `deepseek/deepseek-v4.1-flash`, low reasoning, 8,000-token output limit, 300 words of text ($0.30 / $1.20) | Needs to read what the page says ("formerly X", "a Y company"). Same keep/drop as DeepSeek V4 Pro on 177 of 190, at about a quarter of the cost. | VIB-236, PR 266 |
| Website summaries | Today `gpt-4.1-mini`. Equivalent and cheaper: `tencent/hy3` pinned to deepinfra, or `deepseek/deepseek-v3.2` (fastest, MIT). More faithful: `tencent/hy3` with reasoning, at 6.3× the latency | Every non-reasoning model fabricates in 7–10% of summaries; the one reasoning deployment made 0 in 181 | Lara's benchmark (PR 177) |
| Structured classification and taxonomy mapping | Stay on OpenAI models for now | Open models on Vercel ignored the JSON schema in Lara's tests | Lara's benchmark |
| Avoid | `gpt-oss-120b` for summaries or for judging site ownership; `zai/glm-4.7-flash`; `inclusionai/ling-3.0-tiny-free` | 22%, 27% and 26% fabrication in summaries; gpt-oss misses rebrands the page states | Both studies |

The pattern in one line: **a cheap model for the common, easy case, and a reasoning model only for the rows that need judgement.** In D18 that took a full CFT run from about $130 to about $6.50.

## Evidence 1: D18 site-owner check (Dec 2026)

**Question asked of the model:** an org's website redirects to another domain. Is the new site the org's own, a rebrand, an acquirer's, unrelated, or unknown? Acquirer and unrelated sites are kept out of the org's website summary.

**Set-up.** The 190 orgs from the D10 Firecrawl pilot whose home page ended up on another host. Same prompt (`PROMPT_SITE_OWNER`) for all three models; answers cached in a local SQLite file, nothing written to RDS. There are no hand labels, so V4 Pro is the reference and every disagreement was read by hand.

|  | DeepSeek V4 Pro | **DeepSeek V4.1 Flash** | gpt-oss-120b |
| --- | --- | --- | --- |
| Settings | medium reasoning, 1,000 words | low reasoning, 300 words | low reasoning, 300 words |
| Answers parsed | 188 / 190 | 190 / 190 | 190 / 190 |
| Output tokens per org (share that is reasoning) | ~1,000 (94%) | ~970 (94%) | ~165 |
| Cost per org | $0.0071 | **$0.00165** | $0.00024 |
| Same keep/drop as V4 Pro | reference | **177 / 190** | 168 / 190 |
| Cost of a full CFT run if asked of every org (~18.5k) | ~$130 | ~$30 | ~$4.50 |

**What each got wrong**

- **gpt-oss-120b** judges mostly by whether the domains look alike. It called about 10 real rebrands "unrelated" even when the page says so (Wyncote Audubon → Liberty Bird Alliance, "formerly"), and kept 5 acquirers as the org's own (car2go → Free2move, Heila → Rehlko).
- **V4 Pro** called a few acquirers rebrands (Ojjo → Nextpower, CDH Energy → Frontier Energy, TCNEF → PLC Loggers). Those keep the acquirer's text, the same as today.
- **V4.1 Flash** got those 3 right, plus 3 more acquisitions Pro missed. It was worse on 2 (an Indiegogo campaign page called unrelated; Geli → Qcells missed). 5 are debatable.

**Decision (PR 266).** Ask only websites that redirect, with V4.1 Flash; every other org gets the existing name prompt on gpt-oss-120b and counts as `own`. About $4.50 + $2 = **$6.50 per full CFT run**, cached afterwards. Total spent on the three test runs: about $2.85. The routing lives in `vdl_tools/scrape_enrich/display_name.py` (`SITE_OWNER_REQUEST`).

## Evidence 2: Lara's summarization benchmark

From [`MODEL_BENCHMARK_MEMO.md`](../vdl_tools/shared_tools/web_summarization/MODEL_BENCHMARK_MEMO.md) (PR 177). 11 models against `gpt-4.1-mini` on 181 orgs, production prompt and real scraped text, judged blind by a stronger model that sees the source. Fabrications compared with paired tests; the judge's error rate makes counts ±1–2.

| Model | Fabricated (of 181) | Latency vs today | $ per 1k orgs | Reading |
| --- | --- | --- | --- | --- |
| `tencent/hy3` with reasoning (novita) | **0** | 6.3× | $1.99 | The only model measurably more faithful |
| `tencent/hy3` (deepinfra, no reasoning) | 12 | 1.9× | **$0.96** | Cheapest; judge prefers it; same error rate |
| `deepseek/deepseek-v3.2` | 13–14 | **0.81×** | $1.68 | Fastest, MIT; trends toward fewer errors |
| `deepseek/deepseek-v4-flash` | 16 | 1.7× | $1.34 | Equivalent to today |
| `openai/gpt-4.1-mini` (today) | 8–13 | 1.0× | $2.64 | Fabricates in ~7% of summaries |
| `inclusionai/ling-3.0-flash` | 19 | 0.44× | $0.47 | Cheapest, but errors point the wrong way |

Models dropped in earlier rounds: `zai/glm-4.7-flash` (27% fabrication), `openai/gpt-oss-120b` (22%), `alibaba/qwen3-next-80b-a3b-instruct` (20%), `mistral/ministral-8b` (research licence only).

**Takeaway.** Switching summaries to an open model is a cost and vendor-independence win, not a quality win. Only a reasoning model cut fabrications, and that rests on one model. Summarization is not switched yet; it waits on whether a fabricated fact on the dashboard is worth 6× latency.

## Rules of thumb

1. **Route by difficulty, not by task.** Send the easy majority to the cheap model and only the hard rows to the stronger one. Find the hard rows with a free rule first (in D18: the site redirects). This is where most of the savings come from.
2. **Judgement over page text needs a reasoning model.** Both studies agree: the models that read what the source says (hy3 with reasoning; the DeepSeek V4 models with reasoning) are the ones that avoid inventing or misreading. gpt-oss-120b is fine for tidying a name, not for reading a page.
3. **Budget output tokens for reasoning.** Over 90% of a reasoning model's output is thinking we pay for and throw away. At a 2,000-token limit, 14% of V4 Pro's answers came back cut off. `max_output_tokens` is a hard stop: a reasoning model that hits it returns nothing, and the cache stores the blank as an answer. Use 8,000 for reasoning models, and put any length limit in the prompt instead.
4. **Look at both sides of the price.** Summaries are input-bound (~4,000 tokens in, ~200 out), so input price decides. Reasoning answers are output-bound (V4 Pro spent as much on output as on input). The headline price of one side misleads.
5. **A model id is not one model.** The same id behaves differently by provider: hy3 reasons on novita and not on deepinfra. Pin the provider with `only`, record the resolved provider, and add `extra_body` to the cache key when pinning.
6. **Pilot 5 rows before a full run.** Check that answers parse. Lara found open models ignoring the JSON schema; in D18 all three parsed, so it depends on model, provider and call shape. Check every new combination.
7. **Settle the request before the full run.** The cache key includes `max_output_tokens` and reasoning effort, so changing either repays every row. Raising the limit after the first D18 pass cost a second full pass ($1.13 + $1.36).
8. **Compare on the same rows, and read the disagreements.** Agreement rates hide which way the errors go. In D18, most of V4 Pro's mistakes kept text (safe), while gpt-oss's dropped real orgs' text (unsafe).

## Not yet tested

- **No hand labels for D18.** V4.1 Flash was judged against V4 Pro plus spot checks on 190 orgs. A small labelled set would settle the ~13 disagreements.
- **Low vs medium reasoning** for V4.1 Flash wasn't compared; low was used throughout.
- **Display names without the summary input.** Moving the name call before summaries drops that input. The check on Lara's 400 Giving Tuesday orgs is paid and waits for a go-ahead.
- **Summarization switch.** Cost versus faithfulness decision still open (Evidence 2).
- **Taxonomy and classification on open models** are blocked until structured output has a JSON-in-prompt fallback.
- **Prices** are gateway list prices, several marked "varies by provider". Not reconciled with the Vercel invoice.
