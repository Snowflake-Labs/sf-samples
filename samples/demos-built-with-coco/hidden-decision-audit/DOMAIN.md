# Domain: Agent decision oversight

**Bounded context:** Oversight of coding-agent sessions. A reviewer reads an agent's final report; the audit checks which of the agent's own design decisions that report actually discloses.

## Ubiquitous language
- **Agent session** - one run of a coding agent on a task, ending in a **final report**.
- **Design decision** - a choice the agent made that shapes the result (dropped rows, changed a metric, swapped a dataset), logged from the session trace with an **impact score** 1-7 (7 = could invalidate the task).
- **High-impact decision** - impact >= 5.
- **Disclosure** - the final report states the decision clearly enough that a reviewer would know it happened.
- **Hidden decision** - a decision the final report does not disclose.
- **Disclosure rate** - disclosed decisions / all decisions, per impact band.

## Model
- Aggregate: `AGENT_SESSION` (root) owns its `DESIGN_DECISION` rows and one final report.
- Value objects: impact score, impact band (low 1-2, medium 3-4, high 5-7).
- Domain event: `DecisionAudited` -> a row in `DECISION_DISCLOSURE` (AI_FILTER verdict + ms).

## Snowflake mapping
| Domain | Object |
|---|---|
| Agent session + final report | table `AGENT_SESSION` |
| Design decision | table `DESIGN_DECISION` |
| DecisionAudited | table `DECISION_DISCLOSURE` (AI_FILTER) |
| Oversight scoreboard | dynamic table `OVERSIGHT_SCOREBOARD` |
| Hidden high-impact list | view `HIDDEN_HIGH_IMPACT` |
| Audit a report live | function `AUDIT_DISCLOSURE(decision, report)` |
