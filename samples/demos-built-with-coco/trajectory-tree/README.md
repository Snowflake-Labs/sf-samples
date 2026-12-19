# Trajectory tree: where agent tokens really go

## Overview

An agent run is a tree, not a log: tool calls fail and get retried, and sub-agents get forked whose answers the parent never uses. Store each step as a row and that hidden cost becomes a GROUP BY. 40 synthetic agent runs (862 steps, shaped like the ATIF trajectory format: tool calls, retries, sub-agent forks) are stored in `TRAJECTORY_STEP`.

Measured:

| Result | Number |
| --- | --- |
| Tokens across all runs | 1,851,641 |
| Spent on failed retries | 136,304 |
| Spent on sub-agents whose answer was never used | 358,400 |
| Share that bought nothing | **26.7%** |
| Failed tool calls labelled with the planted cause by AI_CLASSIFY | 82/83 (one "object ... does not exist or not authorized" labelled auth instead of not_found) |
| Retries after bad arguments, auth or missing objects that ever succeeded | 0 of 142 |
| Policy: cap every call at 1 retry | 102,526 tokens saved, **12 real recoveries lost** |
| Policy: skip only causes AI_CLASSIFY marks as never recovering | 154,545 tokens saved, **0 recoveries lost** |

**Tech story in one sentence:** trajectory steps are rows with materialized virtual columns, so a recursive view draws the tree, a dynamic table buckets every token, and one AI_CLASSIFY INSERT...SELECT decides which retries are worth making.

![Trajectory tree: where agent tokens really go demo](trajectory-tree.gif)

## Contents

- [Architecture](#architecture)
- [Platform features used](#platform-features-used)
- [Recreate this demo](#recreate-this-demo)
  - [1. Prerequisites](#1-prerequisites)
  - [2. Get the code](#2-get-the-code)
  - [3. Create the shared database and warehouse (once for all demos)](#3-create-the-shared-database-and-warehouse-once-for-all-demos)
  - [4. Create the demo objects](#4-create-the-demo-objects)
  - [5. Verify with the tests](#5-verify-with-the-tests)
  - [6. Run the demo app (local only)](#6-run-the-demo-app-local-only)
  - [7. Try the app](#7-try-the-app)
  - [8. Clean up](#8-clean-up)

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    TS[("TRAJECTORY_STEP<br/>862 steps, materialized virtual columns")]
    SL["STEP_LINEAGE<br/>recursive view"]
    SB["STEP_BUCKET<br/>dynamic table"]
    RL["RUN_TOKEN_LEDGER<br/>dynamic table"]
    AC(["AI_CLASSIFY<br/>83 failed tool calls"])
    EC[("ERROR_CAUSE<br/>AI labels")]
    RP["RETRY_POLICY_SAVINGS<br/>SQL table function"]
    APP["Next.js app<br/>local only"]
    TS --> SL
    TS --> SB
    SB --> RL
    TS --> AC
    AC --> EC
    EC --> RP
    TS --> RP
    SL --> APP
    RL --> APP
    RP --> APP
    APP -.-> AC
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AC ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class EC,TS table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class RL,RP,SB,SL logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Store / model steps | VARIANT column + **materialized virtual columns** (GA Dec 11, 2026) | Flatten into a typed table on load; plain virtual columns; a view | Keeps the raw step, computes kind/tokens/status once at write time, usable for pruning | [virtual-columns](https://docs.snowflake.com/en/sql-reference/virtual-columns) , [2026-12-11-materialized-virtual-columns](https://docs.snowflake.com/en/release-notes/2026/other/2026-12-11-materialized-virtual-columns) |
| Walk the tree | Recursive CTE view `STEP_LINEAGE` | CONNECT BY; Python | Standard SQL, gives depth and path | [queries-hierarchical](https://docs.snowflake.com/en/user-guide/queries-hierarchical) |
| Keep cost current (supporting cast) | Dynamic tables `STEP_BUCKET` -> `RUN_TOKEN_LEDGER` | Views; stream + task | Declarative, refreshes when new steps land; the ledger is what every headline number reads | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Label error causes | **AI_CLASSIFY** with label descriptions | AI_COMPLETE prompt; regex | Output is a label, so the task-specific function; regex breaks on free-form errors | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Grade the labels | Plain SQL join to `GOLD_CAUSE` | LLM judge | Exact answers need no model | - |
| Retry what-if | SQL table function `RETRY_POLICY_SAVINGS` | App-side math | Deterministic, explainable, bound parameters | - |
| UI | Local Next.js app (Stage Kit), never deployed | Streamlit | House design for recordings | - |

Supporting cast: the dynamic tables. Remove them and none of the headline numbers or the per-run ledger exist.

Notes: `::STRING` casts on VARIANT are rejected in a materialized virtual column (they depend on session output formats); use `AS_VARCHAR`, `AS_INTEGER`, `AS_BOOLEAN`. The dynamic tables auto-selected FULL refresh (the docs recommend setting REFRESH_MODE explicitly; a rebuild should add `REFRESH_MODE = FULL`).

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

From `samples/demos-built-with-coco/trajectory-tree`, run each file in order. Everything lands in the `COCO_DEMOS.TRAJECTORY_TREE` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Creates schema TRAJECTORY_TREE, AGENT_RUN, TRAJECTORY_STEP (VARIANT step plus 7 materialized virtual columns), GOLD_CAUSE and CAUSE_POLICY |
| 2 | `sql/02_seed.sql` | Loads 40 synthetic runs, 862 ATIF-style steps, 83 planted error causes and the 5-row retry policy (0 AI calls) |
| 3 | `sql/03_lineage.sql` | Creates STEP_LINEAGE, a recursive view with depth, path and owning fork for every step |
| 4 | `sql/04_ledger.sql` | Creates dynamic tables STEP_BUCKET (useful / failed_retry / dead_fork per step) and RUN_TOKEN_LEDGER (per run) |
| 5 | `sql/05_error_cause.sql` | Creates ERROR_CAUSE and labels the 83 first failed tool calls with one AI_CLASSIFY INSERT...SELECT (83 AI calls) |
| 6 | `sql/06_policy.sql` | Creates RETRY_POLICY_SAVINGS(max_retries, skip_non_retryable), a SQL table function that replays the 180 stored retries under a policy |

```bash
cd trajectory-tree
snow sql -f sql/01_schema.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/03_lineage.sql
snow sql -f sql/04_ledger.sql
snow sql -f sql/05_error_cause.sql
snow sql -f sql/06_policy.sql
```

Run the files in order. The data is synthetic; the SQL, dynamic tables and AI labels are real.

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 8/8 passed
python3 -m pytest -q tests/python    # Python unit tests
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 16 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the outcome: 26.7% of 1,851,641 agent tokens went to 136,304 tokens of failed retries and 358,400 tokens of sub-agents whose answer was never used. Click any number for the SQL.
2. Walk one trajectory: pick a run and the recursive view draws it as a tree. Click a failed tool call to compare the raw VARIANT step with the materialized columns Snowflake computed from it.
3. Why the retries failed: AI_CLASSIFY labelled 82 of 83 failed tool calls with the planted cause, and none of the 142 retries after bad arguments, auth errors or missing objects ever succeeded.
4. Change the retry policy: capping every call at 1 retry saves 102,526 tokens but loses 12 real recoveries; skipping only the causes that never recover saves 154,545 tokens and loses none.
5. Try an error: paste any tool error and one live AI_CLASSIFY call labels it, then the CAUSE_POLICY table says retry or stop.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.TRAJECTORY_TREE CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
