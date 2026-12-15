# Domain: Agent team scaling

**Bounded context:** a batch of independent work items (invoices whose total must be extracted, each with a known answer key) is handed to an agent team of size N. Each agent works its own lane sequentially; lanes run in parallel. We measure how fast the team reaches 95% of its final score.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Work item | One invoice text plus its expected total (the clear test). |
| Agent attempt | One model call on one work item: answer, latency, pass/fail. |
| Team size | Number of parallel agents (1, 2, 5, 10, 40). |
| Lane | The ordered queue of work items one agent processes (round-robin by item id). |
| Finish time | Cumulative latency of an item inside its lane. |
| Time to 95% | First finish time at which the team has solved 95% of what it will finally solve. |
| Set-based run | One SELECT that calls AI_EXTRACT on every item at once (Snowflake parallelizes it). |

## Entities / value objects / aggregates
- Entity `WorkItem` (item_id) -> table `WORK_ITEM`
- Entity `AgentAttempt` (run_id, item_id) -> table `AGENT_ATTEMPT`
- Value object `TeamSize` -> table `TEAM_SIZE`
- Aggregate `TeamRun` (team_size) -> view `TEAM_TIMELINE`, dynamic table `TEAM_SCOREBOARD`
- Entity `SetBasedRun` -> table `SET_BASED_RUN`

## Domain events
- `AttemptRecorded` -> row in AGENT_ATTEMPT (procedure `RECORD_SEQUENTIAL_ATTEMPTS`)
- `SetBasedRunCompleted` -> row in SET_BASED_RUN (procedure `RUN_SET_BASED`)
- `ScoreboardRefreshed` -> TEAM_SCOREBOARD refresh (TARGET_LAG)
