# Domain: Cross-lab request routing

**Bounded context:** deciding, per request, which Cortex model (from Anthropic or OpenAI) answers it, and proving the
decision against an "always use the frontier model" baseline on pass rate and billed credits.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Routing request | one user task with a known exact expected answer (synthetic eval) |
| Task type | label assigned live by AI_CLASSIFY: extraction, classification, arithmetic, reasoning |
| Route policy | task type -> model; the cheapest model that is good enough for that type |
| Arm | a strategy: `ALWAYS_FRONTIER` (claude-sonnet-4-5 on everything) or `ROUTED` |
| Attempt | one model answer for one request in one arm (tokens from show_details) |
| Grade | deterministic pass/fail: normalized answer = expected answer (plain SQL, no judge) |
| Credit receipt | the credits Snowflake billed for an arm's queries, from CORTEX_AI_FUNCTIONS_USAGE_HISTORY by query id |

## Entities / value objects / aggregates
- Entity `ROUTING_REQUEST` (request_id). Value object `TASK_TYPE`. Entity `ROUTE_POLICY` (task_type).
- Aggregate `ARM_RUN` (run_id, arm) owns `ATTEMPT` rows and its `ARM_QUERY` ids (the receipt keys).

## Domain events
- `RequestClassified` -> row in `REQUEST_CLASSIFICATION`
- `AttemptAnswered` -> row in `ATTEMPT`
- `ArmQueryBilled` -> credits appear in usage history for an `ARM_QUERY.query_id`

## Snowflake mapping
| Domain | Object |
|---|---|
| Routing request | table `ROUTING_REQUEST` |
| Route policy | table `ROUTE_POLICY` |
| RequestClassified | table `REQUEST_CLASSIFICATION` (AI_CLASSIFY) |
| Attempt | table `ATTEMPT` (AI_COMPLETE show_details) |
| Grade | function `GRADE_ANSWER` + view `GRADED_ATTEMPT` |
| Arm scoreboard | dynamic table `ARM_SCOREBOARD` |
| Credit receipt | table `ARM_QUERY` + view `ARM_CREDIT_RECEIPT` |
