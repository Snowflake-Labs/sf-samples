# Domain: finance data incident response

## Bounded context

**Incident response for the finance analytics platform.** An alert says an executive metric moved sharply. The
responder decides whether the move is real or a data defect, sizes the impact, keeps stakeholders informed, and
hands confirmed defects to the team that owns the data. The responder never changes finance data or pipeline code.

Two neighbouring contexts touch it: **finance data** (orders, FX rates, the revenue mart, owned by the finance data
team) and **incident communications** (the people waiting for an answer, here the CFO office).

## Ubiquitous language

| Term | Meaning |
| --- | --- |
| Page | An alert that needs a responder now (here PagerDuty `INC-2291`: revenue down 38.4% day over day) |
| Responder | The Strands Harness agent in `src/pager.py` |
| Evidence | Anything the responder can cite: ops files in `incident/`, and query results from Snowflake |
| Revenue gap | Orders present in `RAW_ORDERS` that never reached `FCT_REVENUE` |
| Status update | A plain-English message for stakeholders: what we know, impact, next step |
| Handoff | A confirmed defect passed to the finance data team, with root cause, evidence SQL and the requested fix |
| Runbook | The rules the responder must follow (`incident/RUNBOOK.md`), including its scope |

## Entities, value objects, aggregates

- **Incident** (aggregate root, id `INC-2291`): owns its status updates and handoffs.
- **StatusUpdate** (entity): posted at, severity, message.
- **Handoff** (entity): title, root cause, evidence SQL, requested fix, status (`OPEN`).
- **Order** (entity, finance context): id, order date, currency, amount, region.
- **FxRate** (value object): rate date, currency, USD rate, loaded at.
- **RevenueFact** (value object): order date, region, order count, USD revenue.

## Domain events

1. `IncidentPaged`: the alert fires; the app or CLI starts the responder.
2. `StatusPosted`: a row lands in `INCIDENT_STATUS`.
3. `RootCauseConfirmed`: the responder and its subagent agree on the cause from evidence.
4. `HandoffOpened`: a row lands in `DATA_TEAM_HANDOFFS`; the finance data team picks it up in CoCo.
5. `PostmortemWritten`: `out/POSTMORTEM.md` is written.

## Mapping to Snowflake and code

| Domain concept | Where it lives |
| --- | --- |
| Order, FxRate, RevenueFact | `COCO_DEMOS.MIDNIGHT_PAGER.RAW_ORDERS`, `FX_RATES`, `FCT_REVENUE` (read-only to the responder) |
| Revenue gap | View `REVENUE_GAP` |
| StatusUpdate | Table `INCIDENT_STATUS`, written only by the `post_status_update` tool |
| Handoff | Table `DATA_TEAM_HANDOFFS`, written only by the `open_data_team_handoff` tool |
| The synthetic incident | Procedure `SEED_INCIDENT()` (Python, seed 7) |
| Responder | `src/pager.py`: `create_harness()` plus three `@tool` functions |
| Model | Cortex REST API, Chat Completions, `openai-gpt-5` |
