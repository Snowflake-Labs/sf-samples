# Migration equivalence: it compiles is not the same as it works

## Overview

12 SQL Server (T-SQL) queries from a fictional retailer are translated to Snowflake SQL by AI_COMPLETE (claude-haiku-5-5, temperature 0) with two prompts. Every translation then runs against the same synthetic data and is compared, row by row, with what SQL Server returns. With a **literal** prompt, **11 of 12 ran but only 7 of 12 gave the same answer: 4 ran fine and returned the wrong result** (shipped orders counted 24 instead of 72, VIP customers 4 instead of 12, a case-sensitive TOP 5, and AVG on integers). With a **behavior-aware** prompt that names the SQL Server defaults to preserve, **12 of 12 matched**, and the equivalence check is what proves it.

Tech story in one sentence: **one INSERT...SELECT with AI_COMPLETE structured outputs writes 24 translations; one Snowflake Scripting procedure runs each next to a reference query and diffs them with a symmetric EXCEPT; a dynamic table keeps the score.**

All data is synthetic (fictional "Northwind Parts"). The 8 behavior traps are SQL Server defaults: case-insensitive collation (compare and sort), trailing-space-insensitive `=` and `LEN`, integer division, integer `AVG`, `CAST(... AS INT)` truncation, and `DATEFIRST 7`. 4 routines are controls with no trap.

![Migration equivalence: it compiles is not the same as it works demo](migration-equivalence.gif)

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
    LR[("LEGACY_ROUTINES<br/>12 T-SQL queries + reference")] --> AI(["AI_COMPLETE<br/>claude-haiku-5-5, 2 prompts"])
    AI --> CV[("CONVERSIONS<br/>24 translations")]
    CV --> G["IS_SAFE_SELECT<br/>UDF guard"]
    G --> CK["CHECK_EQUIVALENCE<br/>procedure: symmetric EXCEPT"]
    D[("ORDERS + CUSTOMERS<br/>synthetic data")] --> CK
    CK --> SB["SCOREBOARD<br/>dynamic table"]
    SB --> APP["Next.js app<br/>local"]
    APP <--> AI
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class CV,D,LR table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class CK,G,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs page followed |
| --- | --- | --- | --- | --- |
| Translate T-SQL | AI_COMPLETE with structured outputs (type literal `OBJECT(snowflake_sql STRING)`) | SnowConvert AI | SnowConvert AI is the product built for this job, but it is a desktop/CLI tool that cannot run in this sandbox; AI_COMPLETE runs in SQL and lets the demo compare two prompts. Output is free-form SQL, which no task-specific AI function returns | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Decide "same answer" | Plain SQL: row count + symmetric EXCEPT in a Snowflake Scripting procedure | An AI judge | Deterministic; a model must never grade equivalence | Snowflake Scripting EXECUTE IMMEDIATE / RESULTSET |
| Run untrusted SQL safely | SQL UDF guard `IS_SAFE_SELECT` (one SELECT/WITH, no write keywords, no 3-part names) + subquery wrap | None | Fewest moving parts | CREATE FUNCTION (SQL UDF) |
| Keep the score current (supporting cast) | Dynamic table `SCOREBOARD` (TARGET_LAG 1 minute) | A view | Re-runs refresh the scoreboard without extra code; the app reads it | [dynamic-tables-about](https://docs.snowflake.com/en/user-guide/dynamic-tables-about) |
| Serve the UI | Local Next.js app (Stage Kit), never deployed | Streamlit | House design for these demos | n/a |

Migration teams should use SnowConvert AI for the conversion itself ([sql-server](https://docs.snowflake.com/en/migrations/snowconvert-docs/general/getting-started/running-snowconvert/supported-languages/sql-server)); the equivalence suite here is the part that applies whatever tool did the conversion.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-5-5`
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

From `samples/demos-built-with-coco/migration-equivalence`, run each file in order. Everything lands in the `COCO_DEMOS.MIGRATION_EQUIVALENCE` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_seed.sql` | Creates the schema, 24 synthetic CUSTOMERS, 120 ORDERS and 12 LEGACY_ROUTINES (T-SQL plus a reference query that reproduces SQL Server's answer) |
| 2 | `sql/02_guard_and_suite.sql` | Creates the IS_SAFE_SELECT guard UDF, CONVERSIONS, EQUIVALENCE_RESULTS and REFERENCE_CHECK tables, the CHECK_EQUIVALENCE, CHECK_REFERENCES and RUN_EQUIVALENCE_SUITE procedures, and the SCOREBOARD dynamic table (0 model calls) |
| 3 | `sql/03_convert_and_check.sql` | Creates CONVERT_ROUTINES and runs it: 24 AI_COMPLETE calls (12 routines x 2 prompts), then the reference self-check, the suite and a scoreboard refresh |
| 4 | `sql/04_live_convert.sql` | Creates the live CONVERT_AND_CHECK procedure and the ROUTINE_VERDICTS view; its smoke test makes 1 AI_COMPLETE call |

```bash
cd migration-equivalence
snow sql -f sql/01_schema_and_seed.sql
snow sql -f sql/02_guard_and_suite.sql
snow sql -f sql/03_convert_and_check.sql
snow sql -f sql/04_live_convert.sql
```

Model output can vary between runs; the suite re-checks whatever SQL comes back.

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 5/5 passed
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npm ci && npx vitest run    # 43 tests pass
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Open the app: the outcome reads 4 of 12 run fine and give the wrong answer with a literal translation (11 of 12 ran, 7 of 12 matched); the behavior-aware prompt matched 12 of 12. Click any underlined number for the SCOREBOARD SQL and the EXCEPT check.
2. On Every routine, keep Literal translation and click R02 Shipped order count; drag the before/after slider: status = 'shipped' is case-insensitive on SQL Server, so the literal copy counts 24 orders instead of 72.
3. Switch to Behavior-aware translation: the bars move from 7 same answers and 4 wrong to 12 and 0, from the 24 stored translations with no model calls.
4. On What does your migration dashboard call done, click Queries converted (12 of 12), Queries that run (11 of 12) and Queries with the same answer (7 of 12).
5. On Convert one live, keep R09 VIP customer count, pick a prompt and click Translate + check: one AI_COMPLETE call and the check stream into the trace. In a test run the behavior-aware prompt matched (1 row, 0 diff rows).
6. On How it works, follow LEGACY_ROUTINES to AI_COMPLETE, CONVERSIONS, IS_SAFE_SELECT, CHECK_EQUIVALENCE and the SCOREBOARD dynamic table; press A for the architecture.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.MIGRATION_EQUIVALENCE CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
