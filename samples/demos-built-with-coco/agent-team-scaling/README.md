# Agent team scaling: one agent vs forty on independent tasks

## Overview

40 synthetic invoices, each with an answer key (the clear test). One agent extracts every total one at a time; a team of N agents splits the queue into N lanes; a single set-based SELECT runs all 40 at once. Every AI_EXTRACT call was timed for real.

![Agent team scaling: one agent vs forty on independent tasks demo](agent-team-scaling.gif)

**Measured (stored run):** 1 agent 69.3 s, 10 agents 7.7 s (95% solved at 7.2 s), one set-based SELECT over all 40: **2.9 s**. 40/40 correct in every case (graded in plain SQL against the answer key). Team-size timelines (2, 5, 10, 40) are computed from the real per-call latencies by lane math, not re-run.

Tech story in one sentence: *one SELECT with AI_EXTRACT is a 40-agent team, because Snowflake runs the calls in parallel.*

## Contents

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
- [Caveats](#caveats)

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    W[("WORK_ITEM<br/>40 invoices + answer key")] --> X(["AI_EXTRACT<br/>one call per item"])
    X --> A[("AGENT_ATTEMPT<br/>latency + pass/fail")]
    X --> S[("SET_BASED_RUN<br/>all 40 in one SELECT")]
    A --> T["TEAM_TIMELINE view<br/>lanes for team sizes"]
    T --> B["TEAM_SCOREBOARD dynamic table<br/>time to 95%"]
    B --> U["Next.js app<br/>local demo UI"]
    S --> U
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class X ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class A,S,W table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class B,T logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class U app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Call a model (field from text) | AI_EXTRACT (default model) | AI_COMPLETE with a prompt | Task-specific function for pulling a field from text; output shape is one field | [ai_extract](https://docs.snowflake.com/en/sql-reference/functions/ai_extract) |
| Grade answers | Plain SQL equality vs expected_total | AI_FILTER judge | Exact answers are deterministic | - |
| Measure per-call latency | Snowflake Scripting procedure with SYSTIMESTAMP around each call | Query history | Direct, per item, no extra privileges | [index](https://docs.snowflake.com/en/developer-guide/snowflake-scripting/index) |
| Keep scoreboard current (supporting cast) | Dynamic table TEAM_SCOREBOARD, TARGET_LAG 1 minute | Plain view, stream + task | Re-runs update the board without a scheduler; runs FULL refresh (subquery in the view) | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Serve the UI | Local Next.js app (snowflake-apps template), never deployed | Streamlit | Needed for the video | - |

Supporting cast: the TEAM_SCOREBOARD dynamic table; remove it and "Run 40 agents" no longer feeds the board.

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

From `samples/demos-built-with-coco/agent-team-scaling`, run each file in order. Everything lands in the `COCO_DEMOS.AGENT_TEAM_SCALING` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_setup.sql` | Creates schema AGENT_TEAM_SCALING, WORK_ITEM (40 synthetic invoices + answer key), TEAM_SIZE, AGENT_ATTEMPT, SET_BASED_RUN. No AI calls. |
| 2 | `sql/02_agents.sql` | Creates procedures RECORD_SEQUENTIAL_ATTEMPTS (one timed AI_EXTRACT per item) and RUN_SET_BASED (one SELECT, AI_EXTRACT on all 40), view TEAM_TIMELINE and dynamic table TEAM_SCOREBOARD. No AI calls. |

```bash
cd agent-team-scaling
snow sql -f sql/01_setup.sql
snow sql -f sql/02_agents.sql
```

### 5. Run the workload

```bash
CALL COCO_DEMOS.AGENT_TEAM_SCALING.RECORD_SEQUENTIAL_ATTEMPTS();
CALL COCO_DEMOS.AGENT_TEAM_SCALING.RUN_SET_BASED();
ALTER DYNAMIC TABLE COCO_DEMOS.AGENT_TEAM_SCALING.TEAM_SCOREBOARD REFRESH;
```

80 AI_EXTRACT calls in total: 40 one at a time (about 70 s) and 40 in one set-based SELECT (about 3 s).

### 6. Verify with the tests

```bash
for f in tests/sql/*.sql; do snow sql -f $f; done    # Each of the 5 tests returns 0 rows
python3 -m pytest tests/python    # Python unit tests
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npx vitest run    # 9 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. The top cards show the stored run: 1 agent took 69.3 s for 40 invoices, one set-based SELECT took 2.9 s, both 40/40 correct.
2. Drag the team-size slider: at 10 agents the team hits 95% solved after 7.2 s, versus 66.2 s for one agent; the purple curve shows solved items over time.
3. Click Run 40 agents: one SELECT calls AI_EXTRACT on all 40 invoices and the card shows correct count and wall time.
4. Paste your own invoice under Try one yourself and click Extract the total: one live AI_EXTRACT call returns the amount due.
5. Click any work item tile to see the invoice, the agent's answer, the answer key and its latency.
6. Open Show me the code on any panel to see the exact SQL that ran.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.AGENT_TEAM_SCALING CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.

## Caveats
Tasks are independent and easy (the total is printed on each invoice); that is exactly where parallelism pays off. Teams of 2-40 are modeled from real per-call latency, without contention; only the set-based 40-at-once run is measured end to end.
