# Domain: Retry budget evaluation

**Bounded context:** evaluating coding models when they are allowed more than one try. Question: does a retry budget (k tries) change which model wins, and what does it cost in tokens?

## Ubiquitous language
| Term | Meaning |
|---|---|
| Coding task | A short Python program; the model must predict its exact printed output. |
| Expected output | What the program really prints, computed by running it (never by a model). |
| Attempt | One model call on one task (attempt number 1..5, temperature 0.8). |
| Grade | Exact match of the normalized answer to the expected output (deterministic). |
| Retry budget (k) | How many attempts a model may use on a task. |
| pass@k | Tasks solved by at least one of the first k attempts. |
| Tokens spent | Real prompt + completion tokens reported by AI_COMPLETE show_details, summed over the first k attempts. |
| Leaderboard | Models ranked by pass@k at a given k. |

## Model
- **Entity** CodingTask (TASK_ID) -> table `CODING_TASK`
- **Entity** Attempt (RUN_ID, TASK_ID, MODEL, ATTEMPT_NO) -> table `MODEL_ATTEMPT`
- **Value object** Grade -> view `ATTEMPT_GRADE` using UDF `NORMALIZE_ANSWER`
- **Value object** TaskOutcome (first successful attempt) -> view `TASK_OUTCOME`
- **Aggregate** Leaderboard (RUN_ID, K) -> dynamic table `RETRY_LEADERBOARD`
- **Domain events** AttemptRecorded (row inserted into MODEL_ATTEMPT) -> LeaderboardRefreshed (dynamic table refresh, TARGET_LAG 1 minute); LiveTryRun (app route /api/try, read-only).
