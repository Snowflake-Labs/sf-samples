# Resumable agent runs

## Overview

An agent that crashes part-way through a refund should not pay the customer twice when it comes back.
24 synthetic refund-agent runs crash at different points of a 5-step playbook (fetch, classify, approve, refund, notify).
Each crashed run is then recovered two ways from the same crashed state:

| Recovery | Refunds paid twice | Approvals asked again | Model calls repeated | Held for a person | Runs finished |
| --- | --- | --- | --- | --- | --- |
| RESTART (run the playbook again from step 1) | 12 | 16 | 20 | 0 | 24 |
| JOURNAL (reuse completed steps, hold unsafe unknowns) | 0 | 0 | 0 | 4 | 20 |

The journal resume reused 68 completed steps. The 4 held runs are the ones whose refund call timed out: the money went
out but no reply came back, so the agent cannot know whether it is safe to try again, and it hands those to a person.
The demo made 48 AI_CLASSIFY calls in total (20 in attempt 1, 24 by RESTART, 4 by JOURNAL). All data is synthetic
(a fictional outdoor retailer); the API keys in the agent context are fake and exist to prove none reach the journal.

**Tech story in one sentence:** every tool call is one transaction that writes STARTED, the effect and COMPLETED to an
append-only journal, so a resume can tell "done", "never started" and "started, outcome unknown" apart.

![Resumable agent runs demo](resumable-agent-runs.gif)

## Contents

- [Architecture](#architecture)
- [How it works](#how-it-works)
- [Platform features used](#platform-features-used)
- [Run it from scratch](#run-it-from-scratch)
- [Recreate this demo](#recreate-this-demo)
  - [1. Prerequisites](#1-prerequisites)
  - [2. Get the code](#2-get-the-code)
  - [3. Create the shared database and warehouse (once for all demos)](#3-create-the-shared-database-and-warehouse-once-for-all-demos)
  - [4. Create the demo objects](#4-create-the-demo-objects)
  - [5. Verify with the tests](#5-verify-with-the-tests)
  - [6. Run the demo app (local only)](#6-run-the-demo-app-local-only)
  - [7. Try the app](#7-try-the-app)
  - [8. Clean up](#8-clean-up)
- [Notes and limits](#notes-and-limits)

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    TK[("REFUND_TICKET<br/>24 synthetic requests")] --> EX["EXECUTE_STEP<br/>procedure, 1 transaction per step"]
    PB[("PLAYBOOK_STEP<br/>5 steps, replay-safe flag")] --> EX
    EX <--> AI(["AI_CLASSIFY<br/>classify_request step"])
    EX --> TE[("TOOL_EFFECT<br/>what really happened")]
    EX --> RD["REDACT_SECRETS<br/>SQL UDF"]
    RD --> RJ[("RUN_JOURNAL<br/>append-only step events")]
    RJ --> RR["RESUME_RUN<br/>procedure: reuse, hold or run"]
    RR --> EX
    RJ --> RS["RUN_STATE<br/>dynamic table"]
    TE --> SB["RECOVERY_SCOREBOARD<br/>view"]
    RS --> SB
    SB --> APP["Next.js app<br/>local"]
    RS --> APP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class PB,RJ,TE,TK table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class EX,RD,RR,RS,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## How it works

```
REFUND_TICKET + PLAYBOOK_STEP
        │
        ▼
EXECUTE_STEP (procedure, BEGIN ... COMMIT per step) ──▶ AI_CLASSIFY (step 2)
   │                    │
   ▼                    ▼
TOOL_EFFECT        REDACT_SECRETS ──▶ RUN_JOURNAL (append-only) ──▶ RUN_STATE (dynamic table)
   │                                       │                              │
   │                                       ▼                              │
   │                         RESUME_RUN (reuse / hold / run) ──▶ EXECUTE_STEP
   ▼                                                                      ▼
RECOVERY_SCOREBOARD (view) ◀──────────────────────────────────────────────┘ ──▶ local Next.js app
```

- `EXECUTE_STEP(run, lane, step, complete)` opens a transaction, writes a STARTED event, does the step's effect
  (AI_CLASSIFY for `classify_request`, a recorded refund for `issue_refund`, ...), writes the effect to
  `TOOL_EFFECT`, writes COMPLETED, and commits. With `complete = FALSE` it models a timed-out call: the effect
  happened, no COMPLETED came back.
- `START_RUN` is attempt 1: it completes steps 1..N and dies (every 6th run's refund times out).
- `RESUME_RUN(run, 'RESTART')` runs all 5 steps again. `RESUME_RUN(run, 'JOURNAL')` reads attempt 1's last status per
  step: COMPLETED is reused, STARTED on a step whose `REPLAY_SAFE` is FALSE is HELD, anything else runs.
- `REDACT_SECRETS` strips `sk_...` keys and bearer tokens before anything is written to the journal.
- The `RUN_STATE` dynamic table folds the journal into one row per run and lane (COMPLETED / HELD_FOR_HUMAN / CRASHED).

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs page followed |
| --- | --- | --- | --- | --- |
| Record each tool call atomically | Snowflake Scripting procedure with BEGIN TRANSACTION / COMMIT | Separate statements in autocommit; a Python procedure | The effect and its journal events commit together, which is the whole point; SQL is enough | [transactions](https://docs.snowflake.com/en/sql-reference/transactions) |
| Classify the refund request (the model call) | AI_CLASSIFY with 3 labels | AI_COMPLETE with a prompt | The output is a label, so the task-specific function fits; no free-form text needed | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Strip credentials from checkpoints | SQL UDF with REGEXP_REPLACE | Masking policy on the journal | The credential must never be stored, not just hidden at read time; deterministic, no model call | n/a (standard SQL function) |
| Keep current run state (supporting cast) | Dynamic table `RUN_STATE`, TARGET_LAG 1 minute | A view; a stream + task | Declarative fold of the append-only journal that stays current as live runs land; the app refreshes it after a live run | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Score the strategies | View `RECOVERY_SCOREBOARD` | A model judge | Counting repeats is deterministic, so plain SQL | n/a |
| UI | Local Next.js app (Stage Kit), never deployed | Streamlit | House design for recordings | n/a |

Supporting cast: the `RUN_STATE` dynamic table. The scoreboard and the run grid read it; remove it and the app has no
per-run status (COMPLETED, HELD_FOR_HUMAN, CRASHED).

Cortex APIs and SDKs: none. All model calls are set-based AI_CLASSIFY inside the procedure, so no REST call is needed.

## Run it from scratch

```bash
snow sql -f sql/01_schema_tables.sql   # schema, 5 tables, REDACT_SECRETS
snow sql -f sql/02_seed.sql            # 24 tickets, 5 playbook steps
snow sql -f sql/03_procedures.sql      # EXECUTE_STEP, START_RUN, RESUME_RUN, RUN_STATE, RECOVERY_SCOREBOARD
snow sql -f sql/04_simulate.sql        # 24 crashed runs, each recovered both ways (48 AI_CLASSIFY calls, ~13 min on X-Small)
python3 tests/run_sql_tests.py         # 7 SQL tests, each prints PASS
cd app && npm ci && npx vitest run     # 55 app tests
SNOWFLAKE_WAREHOUSE=<your warehouse> npx next dev   # http://localhost:3000
```

Tests were written first: `tests/first_run_failing.txt` shows all 7 SQL tests failing before the schema existed;
`tests/last_run.txt` shows them passing.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- [Snowflake CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/index) (`snow`) with a default connection that uses that role
- Node.js 20 or later for the app; Python 3.10 or later with `pytest` and `snowflake-connector-python`

### 2. Get the code

```bash
git clone --filter=blob:none --sparse https://github.com/Snowflake-Labs/sf-samples.git
cd sf-samples
git sparse-checkout set samples/demos-built-with-coco
cd samples/demos-built-with-coco
```

### 3. Create the shared database and warehouse (once for all demos)

```bash
snow sql -f setup.sql
```

This creates the `COCO_DEMOS` database and an X-Small `COCO_DEMOS_WH` warehouse. To use a different warehouse, replace `COCO_DEMOS_WH` in this demo's `sql/` files and set `SNOWFLAKE_WAREHOUSE` for the tests and the app.

### 4. Create the demo objects

From `samples/demos-built-with-coco/resumable-agent-runs`, run each file in order. Everything lands in the `COCO_DEMOS.RESUMABLE_AGENT_RUNS` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_tables.sql` | Creates the schema, REFUND_TICKET, PLAYBOOK_STEP, AGENT_RUN, RUN_JOURNAL, TOOL_EFFECT and the REDACT_SECRETS UDF |
| 2 | `sql/02_seed.sql` | Seeds 24 synthetic refund tickets (each with a fake API key) and the 5-step playbook |
| 3 | `sql/03_procedures.sql` | Creates EXECUTE_STEP (one transaction per step), START_RUN, RESUME_RUN, the RUN_STATE dynamic table and the RECOVERY_SCOREBOARD view |
| 4 | `sql/04_simulate.sql` | Crashes 24 runs and recovers each with RESTART and JOURNAL: 48 AI_CLASSIFY calls, about 13 minutes on X-Small |

```bash
cd resumable-agent-runs
snow sql -f sql/01_schema_tables.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/03_procedures.sql
snow sql -f sql/04_simulate.sql
```

Replace COCO_DEMOS_WH in the scripts with your warehouse.

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 7 lines, each starting with PASS
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npm ci && npx vitest run    # 55 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the outcome: 0 duplicate refunds after 24 crashed runs resumed from the journal, against 12 customers paid twice and 16 approvals asked again when each run starts over. Click any underlined number for the scoreboard SQL.
2. Stop 2: click R04. Its refund call timed out, so attempt 1 shows issue_refund STARTED with no reply. The restart lane refunds $349 again; the journal lane reuses steps 1-3 and holds the refund for a person.
3. Still on stop 2, drag the compare handle: the agent context holds an API key and a bearer token, and the journal stored [REDACTED] for both.
4. Stop 3: pick a crash point. After the refund (8 runs) a restart pays all 8 twice; for the 4 timed-out refunds the journal holds every one for a person.
5. Stop 4: type a refund request, pick where it crashes and click Run, crash, recover. Four real phases stream in (about 40 seconds, at most 3 AI_CLASSIFY calls), then each recovery's repeats and the three lanes. Reset removes only the live rows.
6. Stop 5 shows how it works: EXECUTE_STEP writes STARTED, the effect and COMPLETED in one transaction; RESUME_RUN reads RUN_JOURNAL; the RUN_STATE dynamic table folds it into current state.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.RESUMABLE_AGENT_RUNS CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.

## Notes and limits

- The refund, approval and email effects are recorded rows, not real payments or messages.
- A refund that timed out is held, not retried: whether to retry needs an idempotency key on the payment side or a
  person's check. That is the honest answer when the outcome is unknown.
- `RUN_STATE` uses TARGET_LAG = '1 minute'; the app runs `ALTER DYNAMIC TABLE ... REFRESH` after a live run so the
  new run shows at once.
