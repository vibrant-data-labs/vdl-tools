# Taxonomy mapping engine: keep the code, the skill and the process docs aligned

**When you change a report's format, a step of the process, a decision or a prompt rule, check all of these in the same turn:**

| What | Where |
| -- | -- |
| Engine plan and design note | `docs/TAXONOMY_MAPPING_ENGINE.md` and `docs/TAXONOMY_MAPPING_ENGINE_DESIGN.md` (this repo) |
| Mapping skill | drawdown repo, `.claude/skills/taxonomy-mapping-jev/`: `SKILL.md`, `references/method.md`, `references/code_map.md` |
| Process page | drawdown repo, `reports/taxonomy_mapping_process.html`, and its public copy, "Taxonomy Mapping Process" |
| Reports and the progress page | `reports/` in this folder, and each project's `tuning_choices.py` |

The same applies the other way round: when the skill or the process page improves, check the engine and its reports.

**Check in both directions.**

- If one of them is simply out of date, fix it.
- If one of them disagrees with the change for a good reason, stop and ask Eric. The change itself may need another look.

**Before you finish:**

- Say in one line what was checked, what was updated and what still differs.
- The process page is public. Ask Eric before updating the live copy. Leave out organization names and unpublished comparisons.
- Never commit without Eric's yes.

**Write each thing once.** What each report shows is described on the process page ("The five reports"). The skill holds
the method, and the engine docs hold the steps and the code. Link to the others instead of copying them.
