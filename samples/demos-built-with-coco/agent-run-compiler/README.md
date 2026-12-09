# Agent Run Compiler

## Overview

A refund agent (AI_COMPLETE reading a written policy) handles 40 requests at ~3.95 s per run. Its policy and 20 of its decisions are then *compiled once* (one AI_COMPLETE call, 3.3 s) into a typed workflow spec. A SQL UDF applies that spec to every request: 22.3 ms per run, 40/40 correct, 40/40 parity with the agent. Break-even after 1 repeat.

Tech story in one sentence: *one AI_COMPLETE call turns a written policy plus past agent runs into a typed spec, and a SQL UDF replaces the agent from then on.*

![Agent Run Compiler demo](agent-run-compiler.gif)

## Contents

- [Architecture](#architecture)
- [Platform features used](#platform-features-used)
- [Results](#results)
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
    REQ[("REFUND_REQUESTS<br/>table")] --> AGENT(["RUN_AGENT<br/>AI_COMPLETE, structured output"])
    AGENT --> RUNS[("AGENT_RUNS<br/>table")]
    RUNS --> COMPILE(["COMPILE_WORKFLOW<br/>one AI_COMPLETE call: typed spec"])
    COMPILE --> SPEC[("COMPILED_WORKFLOWS<br/>table")]
    REQ --> APPLY["APPLY_COMPILED_WORKFLOW<br/>SQL UDF, no model"]
    SPEC --> APPLY
    APPLY --> CRUNS[("COMPILED_RUNS<br/>table")]
    RUNS --> SCORE["PARITY_SCOREBOARD<br/>dynamic table"]
    CRUNS --> SCORE
    EXP["EXPECTED_DECISION<br/>SQL UDF"] --> SCORE
    SCORE --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AGENT,COMPILE ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class CRUNS,REQ,RUNS,SPEC table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class APPLY,EXP,SCORE logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Agent decision | AI_COMPLETE + type-literal structured output | AI_CLASSIFY | Need the reasoning text as well as the label; the reasoning is what gets compiled | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Compile | AI_COMPLETE structured output (typed OBJECT) | AI_EXTRACT | Returns an arbitrary typed spec with NUMBER/BOOLEAN fields no task function returns | same |
| Execute workflow | SQL UDF `APPLY_COMPILED_WORKFLOW` | Python UDF, procedure | Deterministic, fewest parts, fastest | [udf-sql-introduction](https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-introduction) |
| Grade | SQL UDF `EXPECTED_DECISION` | LLM judge | Exact answers are graded in plain SQL | same |
| Orchestrate + time | Snowflake Scripting procedures | Tasks | Need per-call timing; tasks not required for a demo | [stored-procedures-snowflake-scripting](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-snowflake-scripting) |
| Supporting cast | Dynamic table `PARITY_SCOREBOARD` | View | Keeps the scoreboard current as new runs land (target lag 5 min, refreshed explicitly after a compiled batch) | [target-lag](https://docs.snowflake.com/en/user-guide/dynamic-tables/target-lag) , [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Cost | Small sample (41 AI calls), X-Small warehouse | | Per AI cost guidance | [ai-func-cost-management](https://docs.snowflake.com/en/user-guide/snowflake-cortex/ai-func-cost-management) |

Model: `claude-sonnet-4-5` (verified available in this account). Timings are wall-clock inside Snowflake procedures; the compiled per-run figure is the batch time divided by 40 (it includes temp-table creation overhead). The app's "Try it" timings are round trips from the local app.

## Results
| Metric | Agent | Compiled |
|---|---|---|
| ms per run | 3,951 | 22.33 |
| correct vs policy (of 40) | 40 | 40 |
| parity with agent | | 40/40 |
| compile cost | | 3,336 ms (1 AI call, 20 past runs as input) |
| break-even | | 1 repeat |

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-sonnet-4-5`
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

From `samples/demos-built-with-coco/agent-run-compiler`, run each file in order. Everything lands in the `COCO_DEMOS.AGENT_RUN_COMPILER` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_setup.sql` | Schema, refund policies and requests, the expected-decision function, and the agent and compiled-workflow procedures |

```bash
cd agent-run-compiler
snow sql -f sql/01_setup.sql
```

### 5. Run the workload

```bash
snow sql -q "USE SCHEMA COCO_DEMOS.AGENT_RUN_COMPILER; CALL RUN_AGENT_BATCH(40); CALL COMPILE_WORKFLOW(); CALL RUN_COMPILED_BATCH();"
```

Runs the agent on 40 requests (one AI_COMPLETE call each), compiles its repeated decisions into a typed workflow (one more AI_COMPLETE call), then replays the requests through the compiled SQL with no model calls.

### 6. Verify with the tests

```bash
for f in tests/sql/*.sql; do snow sql -f "$f"; done    # each file returns 0 rows when it passes (3 files)
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 11 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. The KPI strip compares the two paths over 40 requests: about 3.95 s per agent run against about 22 ms per compiled run, with 40/40 correct decisions for both.
2. In **Try a refund request**, enter $240, 12 days, condition new, tier standard, and click **Run both paths**. The agent escalates after a few seconds and explains its reasoning; the compiled workflow reaches the same decision in a few hundred milliseconds. **Show me the code** shows both statements.
3. Drag the **What-if** slider to 1,000 repeats: about 66 minutes with the agent against about 26 seconds to compile once and run SQL.
4. Click a run row to see the agent's reasoning next to the compiled answer. **Recompile workflow** rebuilds the spec live (one AI call; the app allows 5 per session).
5. Open **How it works** for the five-box diagram with real object names and the one-line UDF call.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.AGENT_RUN_COMPILER CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.

## Caveats
- Synthetic data, one simple policy, so the compiled spec is just four fields. Real policies with fuzzy rules would not compile this cleanly; the dynamic table's parity column is the guard that tells you when to fall back to the agent.
- Break-even of 1 ignores the 20 agent runs used as compile input (those runs produced real answers anyway).
