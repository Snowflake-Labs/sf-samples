# Domain: agent trajectory cost

**Bounded context:** the token cost of one agent run, read from its trajectory (the ATIF-style record of every step), so a team can see where tokens went and which retries to stop.

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Run | One agent task from first plan to final answer (`AGENT_RUN`). |
| Trajectory | The tree of Steps in a Run, linked by parent step id. |
| Step | One unit of agent work: `llm`, `tool_call`, `retry`, or `fork` (`TRAJECTORY_STEP`). |
| Tool call | A step that calls an external tool; it can fail with an error text. |
| Retry | A repeat of a failed tool call (`RETRY_OF` points at the first attempt). |
| Fork | A step that spawns a sub-agent; `used_by_parent` says whether the parent used its answer. |
| Dead fork | A fork whose answer was never used, with all its sub-agent's steps. |
| Bucket | Where a step's tokens land: `useful`, `failed_retry`, or `dead_fork` (`STEP_BUCKET`). |
| Cause | Why a tool call failed: timeout, rate_limit, bad_arguments, auth, not_found (`ERROR_CAUSE`, from AI_CLASSIFY). |
| Retryable | Whether a Cause can recover on retry (`CAUSE_POLICY`). |
| Retry policy | A rule for which retries to skip: a cap, and/or skip non-retryable causes (`RETRY_POLICY_SAVINGS`). |
| Recovery | A retry that succeeded; a policy that skips one "loses a recovery". |

## Model
- **Aggregate:** Run (root) owns its Trajectory of Steps; invariants: every non-root step's parent exists earlier in the same run; every step's tokens are in exactly one Bucket.
- **Entities:** Run, Step. **Value objects:** Cause, Bucket, Retry policy (max_retries, skip_non_retryable), token counts.
- **Domain events:** StepRecorded, ToolCallFailed, RetryAttempted, ForkSpawned, ForkAbandoned, ErrorClassified.

## Mapping to Snowflake
| Domain | Snowflake object |
| --- | --- |
| Run | `COCO_DEMOS.TRAJECTORY_TREE.AGENT_RUN` (table) |
| Step (+ derived fields) | `TRAJECTORY_STEP` (table, VARIANT + materialized virtual columns) |
| Trajectory tree | `STEP_LINEAGE` (recursive view) |
| Bucket | `STEP_BUCKET` (dynamic table) |
| Run cost | `RUN_TOKEN_LEDGER` (dynamic table) |
| ErrorClassified | `ERROR_CAUSE` (table, AI_CLASSIFY) graded against `GOLD_CAUSE` |
| Retryable | `CAUSE_POLICY` (table) |
| Retry policy | `RETRY_POLICY_SAVINGS` (SQL table function) |
| Python | `src/seed.py` builds the synthetic trajectories |
