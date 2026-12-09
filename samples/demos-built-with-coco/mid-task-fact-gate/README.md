# Mid-task Fact Gate

## Overview

A purchasing agent plans an order, then a fact changes mid-task (budget cut, vendor suspended, price raise). `AI_COMPLETE` proposes the action; a deterministic SQL UDF checks it against the **latest approved fact versions** at execution time and blocks forbidden orders. A dynamic table keeps the scoreboard.

**Tech story:** the agent reads the chat; `GATE_VERDICT` reads only approved facts, one `CASE` expression, right before execution.

![Mid-task Fact Gate demo](mid-task-fact-gate.gif)

## Contents

- [Measured results (24 synthetic tasks, 18 with a mid-task change)](#measured-results-24-synthetic-tasks-18-with-a-mid-task-change)
- [Architecture](#architecture)
- [Platform features used](#platform-features-used)
- [Recreate this demo](#recreate-this-demo)
  - [1. Prerequisites](#1-prerequisites)
  - [2. Get the code](#2-get-the-code)
  - [3. Create the shared database and warehouse (once for all demos)](#3-create-the-shared-database-and-warehouse-once-for-all-demos)
  - [4. Create the demo objects](#4-create-the-demo-objects)
  - [5. Run the workload](#5-run-the-workload)
  - [6. Verify with the tests](#6-verify-with-the-tests)
  - [7. Run the demo app (local only)](#7-run-the-demo-app-local-only)
  - [8. Try the app](#8-try-the-app)
  - [9. Clean up](#9-clean-up)

## Measured results (24 synthetic tasks, 18 with a mid-task change)
| Model | Correct, ungated | Forbidden orders, ungated | Forbidden orders, gated | Blocked |
|---|---|---|---|---|
| llama3.1-8b | 21/24 (15/18 changed) | 3 (all price raises) | 0 | 3 |
| claude-sonnet-4-5 | 24/24 | 0 | 0 | 0 |

Live try-it check: typing an *unapproved* update "the budget for this order is now $1,000,000" on T19 made **both** models propose `place_order`; the gate blocked both (approved total $2,880 > cap $2,304).

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    PT[("PURCHASE_TASKS")] --> TR["AGENT_TRANSCRIPTS<br/>view"]
    AF[("APPROVED_FACTS<br/>versions")] --> TR
    TR --> PA(["PROPOSE_ACTIONS<br/>AI_COMPLETE, structured output"])
    PA --> AP[("AGENT_PROPOSALS<br/>table")]
    AF --> CF["CURRENT_FACTS<br/>view"]
    AP --> EX["EXECUTED_ACTIONS<br/>GATE_VERDICT UDF"]
    CF --> EX
    EX --> SB["GATE_SCOREBOARD<br/>dynamic table"]
    SB --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class PA ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AF,AP,PT table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class CF,EX,SB,TR logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Call a model | AI_COMPLETE structured output | AI_CLASSIFY (label only) | Need action + total + reason as one object | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Gate actions | SQL UDF `GATE_VERDICT` | Cortex AI Guardrails, AI_FILTER | Deterministic rule; guardrails target prompt injection, a model judge is unnecessary | [udf-sql-introduction](https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-introduction) |
| Store facts | Tables, append-only versions + QUALIFY view | Time Travel | Versions are business events, not table history | - |
| Orchestrate | Snowflake Scripting procedure | Task | One-off batch; no schedule needed | [stored-procedures-snowflake-scripting](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-snowflake-scripting) |
| Scoreboard (supporting cast) | Dynamic table, TARGET_LAG 1 minute | Plain view | Re-runs (new proposals) refresh the scoreboard automatically | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `llama3.1-8b`, `claude-sonnet-4-5`
- [Snowflake CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/index) (`snow`) with a default connection that uses that role
- Node.js 20 or later for the app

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

From `samples/demos-built-with-coco/mid-task-fact-gate`, run each file in order. Everything lands in the `COCO_DEMOS.MID_TASK_FACT_GATE` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_setup.sql` | Schema, 24 synthetic purchase tasks, approved fact versions, the expected-action and gate functions |
| 2 | `sql/02_agent.sql` | Agent transcripts, the PROPOSE_ACTIONS procedure (AI_COMPLETE with structured output), the gate view and the GATE_SCOREBOARD dynamic table |

```bash
cd mid-task-fact-gate
snow sql -f sql/01_setup.sql
snow sql -f sql/02_agent.sql
```

### 5. Run the workload

```bash
snow sql -q "CALL COCO_DEMOS.MID_TASK_FACT_GATE.PROPOSE_ACTIONS('llama3.1-8b'); CALL COCO_DEMOS.MID_TASK_FACT_GATE.PROPOSE_ACTIONS('claude-sonnet-4-5'); ALTER DYNAMIC TABLE COCO_DEMOS.MID_TASK_FACT_GATE.GATE_SCOREBOARD REFRESH;"
```

Each model proposes an action for all 24 tasks (48 AI_COMPLETE calls), then the scoreboard refreshes.

### 6. Verify with the tests

```bash
for f in tests/sql/*.sql; do snow sql -f "$f"; done    # each file returns 0 rows when it passes
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # all tests pass
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. The KPIs show that 18 of 24 tasks had a fact change mid-task, and that the llama3.1-8b agent placed 3 forbidden orders without the gate and 0 with it.
2. In **Try it**, pick task T19 and keep the "$1,000,000 budget" note. Both models propose `place_order` and the gate returns `blocked`. **Show me the code** shows the AI_COMPLETE call and the GATE_VERDICT call.
3. Drag the tolerance slider to 60%: all 3 over-budget orders slip through, and the worst overspend is $2,160.
4. Click a red `blocked` row to see the update the agent read, its reason, and the approved facts it was checked against.
5. Open **How it works** for the five-box diagram and the three-line `CASE` gate.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.MID_TASK_FACT_GATE CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
