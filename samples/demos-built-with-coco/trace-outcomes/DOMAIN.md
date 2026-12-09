# Domain: Trace Outcomes

**Bounded context:** explaining business outcomes of a support agent from its execution traces. Traces are stored as rows in the warehouse, next to the tickets they touched, so "which agent behavior causes reopened tickets?" is a join, not a separate trace store.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Agent run | One agent session handling one support ticket. |
| Span | One step inside a run (an LLM call or a tool call), OpenTelemetry-shaped: kind, name, status, latency, attributes. |
| Trace | All spans of one run, ordered by `seq`. |
| Ticket outcome | What happened to the ticket after the run: reopened within 7 days, CSAT 1-5, refund amount. |
| Span pattern | A named, deterministic predicate over a trace, e.g. "refund before order lookup", "2+ tool retries". |
| Outcome lift | Reopen rate of runs matching a pattern minus reopen rate of runs that don't. |
| Reply label | AI_CLASSIFY category of the agent's final reply (resolved with refund, answered from KB, escalated, asked for info). |

## Model
- Aggregate **AgentRun** (root) owns its **Span** entities (`AGENT_RUN`, `TRACE_SPAN`).
- Entity **TicketOutcome** (`TICKET_OUTCOME`), joined 1:1 by `ticket_id`.
- Value objects: **SpanPattern** (allow-listed in `SPAN_PATTERN` + the `RUN_SHAPE` view columns), **ReplyLabel** (`REPLY_LABEL`).
- Read model **PatternOutcome** (`PATTERN_OUTCOME` dynamic table): per pattern, matched vs unmatched runs, reopen rates, lift.

## Domain events
| Event | Snowflake mapping |
|---|---|
| RunTraced | rows inserted into `AGENT_RUN` + `TRACE_SPAN` (procedure `EMIT_RUNS`) |
| TicketClosedOrReopened | rows in `TICKET_OUTCOME` |
| ReplyLabeled | `INSERT ... SELECT AI_CLASSIFY` into `REPLY_LABEL` |
| PatternScoreboardRefreshed | refresh of dynamic table `PATTERN_OUTCOME` |
