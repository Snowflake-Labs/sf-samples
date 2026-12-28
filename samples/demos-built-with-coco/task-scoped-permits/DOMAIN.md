# Domain: task-scoped agent permits

**Bounded context:** a customer-service agent at a fictional outdoor retailer (Ridgeline Outfitters) acts on
customer records. The question this context answers: *for this one task, which customer fields may the agent read,
and is there a record of what it did?* A role grant answers "everything the role can see"; a permit answers "what
this task's purpose needs".

## Ubiquitous language

| Term | Meaning | Snowflake object |
| --- | --- | --- |
| Customer record | One synthetic customer, 12 fields | `CUSTOMER` (table) |
| Data category | What kind of field a column holds: KEY, CONTACT, IDENTITY, PAYMENT, ORDER, PREFERENCE | `DATA_CATEGORY` (object tag on each column) |
| Personal field | A field in CONTACT, IDENTITY or PAYMENT | derived from the tag value |
| Agent task | One request the agent must handle, about one customer | `AGENT_TASK` (table) |
| Purpose | Why the task runs (ORDER_STATUS, ADDRESS_UPDATE, REFUND_REVIEW, LOYALTY_OFFER, OUT_OF_SCOPE) | `PURPOSE` (table), labeled by `AI_CLASSIFY` |
| Permit | The data categories one purpose may read, plus its row rule (LOYALTY_OFFER needs marketing opt-in) | `PURPOSE_PERMIT` + `PURPOSE.REQUIRES_OPT_IN` |
| Access mode | ROLE_GRANT (read the whole record) or PERMIT (read only what the purpose's permit allows) | argument to `RUN_TASK` |
| Decision | ALLOWED, DENIED_PURPOSE (no permit for this purpose), DENIED_ROW (row rule fails) | `EXECUTION_LOG.DECISION` |
| Execution log entry | One append-only record per task run: purpose, decision, fields read, the data returned | `EXECUTION_LOG` (table) |

## Model

- **Aggregate:** Agent task (a task, its purpose and its execution log entries).
- **Entities:** Customer record, Agent task, Purpose.
- **Value objects:** Data category, Permit (purpose -> categories), Decision.
- **Domain events:** `TaskClassified` (AI_CLASSIFY wrote a purpose), `TaskExecuted` (RUN_TASK wrote a log entry),
  `TaskDenied` (a log entry with a DENIED_* decision and no data).

## Mapping

- `COLUMN_CATEGORY` (view) reads the DATA_CATEGORY tags with `TAG_REFERENCES_ALL_COLUMNS`, so changing a tag changes
  what every permit exposes on the next call.
- `RUN_TASK(task_id, mode, run_label)` (procedure) is the agent's only read path: it builds the record with
  `OBJECT_CONSTRUCT(*)`, keeps only the permitted keys with `OBJECT_PICK`, applies the row rule and writes one
  `EXECUTION_LOG` row.
- `PERMIT_SCOREBOARD` (view) compares the two modes over the stored run.
