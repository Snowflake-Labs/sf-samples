# Domain: Self-Test Gap

**Bounded context:** Acceptance of agent-written code. A *Builder* (an LLM) receives a *Coding Task*, writes a *Solution*
and its own *Self Tests*. The *Acceptance Gate* runs the solution against a *Hidden Answer Key* the builder never sees.
A solution ships only when the hidden key passes.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Coding Task | A short spec for one `solve()` function, with edge-case rules written in plain words |
| Builder | The model that writes the solution and its self tests (`claude-haiku-4-5`, `llama3.3-70b`) |
| Attempt | One builder's solution + self tests for one task |
| Self Tests | Test cases (args, expected) written by the builder itself |
| Hidden Answer Key | Test cases written by the task owner, never shown to the builder |
| Verdict | {passed, total, failures} from running a test set |
| False Green | An attempt that passes all its self tests but fails the hidden key |
| Acceptance Gate | Rule: ship iff hidden key passes 100% |

## Entities / value objects / aggregates
- Aggregate **Attempt** (entity, id = attempt_id) holds the Solution code and Self Tests (value objects) and two Verdicts.
- **Coding Task** (entity, id = task_id) owns its Hidden Answer Key (value object list).
- **Verdict** is a value object.

## Domain events
- `AttemptWritten` (row inserted into ATTEMPTS by AI_COMPLETE)
- `AttemptGraded` (verdicts computed by RUN_TESTS in the GATE dynamic table)
- `FalseGreenDetected` (self_pass AND NOT hidden_pass)

## Snowflake mapping
| Domain | Object |
|---|---|
| Coding Task + Hidden Answer Key | `COCO_DEMOS.SELF_TEST_GAP.CODING_TASKS` |
| Attempt | `COCO_DEMOS.SELF_TEST_GAP.ATTEMPTS` |
| Verdict | `RUN_TESTS(code, tests)` Python UDF |
| Acceptance Gate | dynamic table `ACCEPTANCE_GATE` |
| Scoreboard | view `GAP_SCOREBOARD` |
| Write an attempt | procedure `WRITE_ATTEMPT(task_id, model)` |
