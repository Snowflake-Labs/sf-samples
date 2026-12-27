# Domain model: Resumable agent runs

## Bounded context
**Agent run recovery.** A refund agent works through a fixed five-step playbook for each refund ticket. Runs crash
(process dies, tool call times out). The context owns how a crashed run gets back on its feet without doing
real-world things twice.

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Refund ticket | A customer's refund request: message, amount, and the agent context (which carries a credential). |
| Playbook step | One of five ordered tool calls: fetch_ticket, classify_request, get_approval, issue_refund, notify_customer. |
| Replay-safe | A step that can be run again without harm (reads, the model call, an email with an idempotency key). `issue_refund` is not replay-safe. |
| Agent run | One attempt to work a ticket through the playbook. |
| Crash point | The last step that completed before the run died. |
| Timed-out call | A step that STARTED, really happened in the world, but never reported COMPLETED. |
| Run journal | Append-only record of every step event (STARTED, COMPLETED, REUSED, HELD), with credentials stripped. |
| Tool effect | Something that actually happened in the world: a model call, an approval request, a refund, an email. |
| Recovery strategy | RESTART (run the playbook again from step 1) or JOURNAL (read the journal, reuse completed steps, hold unsafe unknowns for a human). |
| Duplicate refund | A refund issued again for a run that had already issued one. |
| Held for human | A run the JOURNAL strategy stops because an unsafe step's outcome is unknown. |

## Entities, value objects, aggregates
- **Aggregate: AgentRun** (root) with its journal events and tool effects. Invariant: a non-replay-safe step whose
  outcome is unknown is never executed again automatically.
- **Entity: RefundTicket.** **Value objects:** PlaybookStep (step_no, tool, kind, replay_safe), CrashPoint, Lane
  (ATTEMPT1 / RESTART / JOURNAL / LIVE_*), RedactedArgs.

## Domain events
`StepStarted`, `StepCompleted`, `StepReused`, `RunHeldForHuman`, `RefundIssued`, `ApprovalRequested`, `ModelCalled`.

## Mapping to Snowflake
| Domain | Object |
| --- | --- |
| RefundTicket | table `REFUND_TICKET` |
| PlaybookStep | table `PLAYBOOK_STEP` |
| AgentRun | table `AGENT_RUN` |
| Run journal | table `RUN_JOURNAL` (append-only; written in the same transaction as the effect) |
| Tool effect | table `TOOL_EFFECT` |
| RedactedArgs | SQL UDF `REDACT_SECRETS` |
| Step execution | procedure `EXECUTE_STEP` (one transaction: STARTED, effect, COMPLETED) |
| Start / crash a run | procedure `START_RUN` |
| Recovery strategy | procedure `RESUME_RUN(run_id, strategy)` |
| Current run state | dynamic table `RUN_STATE` |
| Scoreboard | view `RECOVERY_SCOREBOARD` |
| classify_request | `AI_CLASSIFY` |
