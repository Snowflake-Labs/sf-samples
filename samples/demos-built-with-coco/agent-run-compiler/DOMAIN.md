# Domain: Agent Run Compiler

**Bounded context:** Refund triage. A support agent decides each refund request (APPROVE / ESCALATE / DENY) by reading a written policy. After the same kind of request repeats, the agent's runs are *compiled* once into a typed workflow spec that plain SQL executes in milliseconds.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Refund request | One customer ask: amount, days since delivery, item condition, customer tier |
| Policy | The written rules the agent reads (prose) |
| Agent run | One model call that reads the policy + request and returns a decision with a reason |
| Compiled workflow | A typed spec (thresholds, flags) extracted once from the policy and sample agent runs |
| Compiled run | The deterministic SQL function applying a compiled workflow to a request |
| Expected decision | Ground truth from the policy, written as plain SQL |
| Parity | Share of requests where compiled run == agent run (and == expected) |
| Break-even | Number of repeats after which compile cost < cumulative agent latency saved |

## Entities / value objects / aggregates
- Entity `RefundRequest` (REQUEST_ID) -> table `REFUND_REQUESTS`
- Value object `Decision` (APPROVE/ESCALATE/DENY + reason)
- Entity `AgentRun` -> table `AGENT_RUNS`
- Aggregate root `CompiledWorkflow` (version, typed spec, compile_ms) -> table `COMPILED_WORKFLOWS`
- Entity `CompiledRun` -> table `COMPILED_RUNS`
- Policy -> table `WORKFLOW_POLICIES`

## Domain events
- `AgentRunCompleted` -> row in AGENT_RUNS
- `WorkflowCompiled` -> row in COMPILED_WORKFLOWS
- `CompiledRunCompleted` -> row in COMPILED_RUNS
- `ParityMeasured` -> dynamic table `PARITY_SCOREBOARD` refreshes

## Snowflake mapping
- Agent run: `AI_COMPLETE` with a type-literal structured output (free-form reasoning + decision)
- Compile: one `AI_COMPLETE` with a typed spec (structured object no task function returns)
- Compiled run: SQL UDF `APPLY_COMPILED_WORKFLOW`
- Expected: SQL UDF `EXPECTED_DECISION`
- Scoreboard: dynamic table `PARITY_SCOREBOARD`
