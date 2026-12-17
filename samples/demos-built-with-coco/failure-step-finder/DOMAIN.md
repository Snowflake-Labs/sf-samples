# Domain: failure step finder

**Bounded context:** post-mortem of failed AI agent runs. Given a run that ended badly, find the first step where the agent went wrong (the root cause), not the step where the failure became visible (the symptom).

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Failed run | One agent session that ended with a wrong or harmful outcome |
| Run step | One numbered event in the run: a user message, an agent message, a tool call or a tool result |
| Transcript | The run's steps rendered in order, `[step n] actor/kind: content` |
| Root-cause step | The first step where the agent went wrong (labeled ground truth) |
| Symptom | Where the failure shows up, usually the final step |
| Failure kind | WRONG_ARG, IGNORED_ERROR, SKIPPED_LOOKUP, MISREAD_REQUEST, HALLUCINATED_ANSWER |
| Judge | Something that names a step: the last-step baseline, the small model judge, the large model judge |
| Step verdict | One judge's answer for one run: step, kind, reason, tokens |
| Scoreboard | Per-judge hits against the labeled root cause |

## Model
- **Aggregate FailedRun** (entity, id RUN_ID) owns its ordered **RunStep** values and the labeled root cause + failure kind.
- **Judge** (value object): a name plus how it decides (rule or model).
- **StepVerdict** (entity, key RUN_ID + JUDGE): predicted step, kind, reason, prompt/completion tokens.
- **Scoreboard** (read model): exact hits, within-one hits, kind hits, tokens per judge.

## Domain events
- `RunFailed` (a run is recorded in FAILED_RUN with its steps)
- `RunJudged` (a judge writes a StepVerdict)
- `ScoreboardRefreshed` (JUDGE_SCOREBOARD refreshes after new verdicts)

## Mapping to Snowflake
| Domain | Object |
| --- | --- |
| FailedRun | `COCO_DEMOS.FAILURE_STEP_FINDER.FAILED_RUN` |
| RunStep | `RUN_STEP` |
| Transcript | `RUN_TRANSCRIPT` view |
| Judge prompt | `JUDGE_PROMPT` SQL UDF |
| Small / large judge | `FIND_FAILURE_STEP_SMALL` / `FIND_FAILURE_STEP_LARGE` SQL UDFs (AI_COMPLETE) |
| StepVerdict | `STEP_VERDICT` |
| RunJudged for all runs | `RUN_JUDGES()` procedure |
| Scoreboard | `JUDGE_SCOREBOARD` dynamic table |
| App domain module | `app/lib/domain.ts` |
