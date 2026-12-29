# Domain model: General agent first

## Bounded context
**Workflow onboarding.** A team adds a new kind of work (a "vertical": triage, extraction, policy checks, order math) and
must decide how to run it: one general model call over governed data, or a bespoke pipeline of task-specific steps.
The rule of this context: start general, and promote a bespoke step only when the graded test set proves it wins.

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Vertical | A family of work items with one job and one gold answer per item (TRIAGE, EXTRACT, POLICY, MATH). |
| Work item | One case to solve: input text or record plus its gold answer. |
| Strategy | How a work item is solved: `GENERAL` (one AI_COMPLETE call with a generic instruction) or `BESPOKE` (the purpose-built step for that vertical). |
| Attempt | One strategy's answer for one work item, with timing. |
| Grade | Plain-SQL comparison of an attempt with the gold answer (exact label, cent-exact amount, yes/no). |
| Promotion rule | Bespoke replaces general for a vertical only if it is right on at least `min_gain` more items. |
| Verdict | `KEEP_GENERAL` or `PROMOTE_BESPOKE` per vertical. |

## Entities, value objects, aggregates
- **WorkItem** (entity, `WORK_ITEM`): item_id, vertical, input_text, gold_answer.
- **Attempt** (entity, `ATTEMPT`): item_id, strategy, answer, elapsed_ms, model_calls, run_id.
- **Grade** (value object, view `GRADED_ATTEMPT`): is_correct.
- **Scoreboard** (aggregate, dynamic table `VERTICAL_SCOREBOARD`): per vertical, general vs bespoke correct counts.
- **Verdict** (value object, function `PROMOTION_VERDICT(general, bespoke, min_gain)`).

## Domain events
- `AttemptRecorded` -> a row in ATTEMPT (procedure `RUN_STRATEGY`).
- `ScoreboardRefreshed` -> dynamic table refresh.
- `VerdictChanged` -> what-if on `min_gain` in the app (read-only).

## Mapping to Snowflake
| Domain | Object |
| --- | --- |
| WorkItem | `COCO_DEMOS.GENERAL_AGENT_FIRST.WORK_ITEM` table |
| Attempt | `ATTEMPT` table |
| General strategy | `AI_COMPLETE` (claude-haiku-4-5) inside `RUN_STRATEGY` |
| Bespoke steps | `AI_CLASSIFY` (TRIAGE), `AI_EXTRACT` (EXTRACT), `AI_FILTER` (POLICY), plain SQL (MATH) |
| Grade | `GRADED_ATTEMPT` view |
| Scoreboard | `VERTICAL_SCOREBOARD` dynamic table |
| Verdict | `PROMOTION_VERDICT` SQL UDF |
| Try-it | `SOLVE_ONE` procedure (live, both strategies on viewer input) |
