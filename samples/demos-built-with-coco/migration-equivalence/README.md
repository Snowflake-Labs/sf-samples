# Migration equivalence: AIM converts the SQL, the suite proves the answer

## Overview

12 SQL Server (T-SQL) queries from a fictional retailer are converted to Snowflake SQL by **AIM (SnowConvert AI, `scai`)**, Snowflake's migration tool, with the tables' T-SQL DDL as context. Every conversion then runs against the same synthetic data and is compared, row by row, with what SQL Server returns. **AIM's 12 of 12 ran and 8 of 12 gave the same answer.** It fixed integer division, `LEN`, `CAST(... AS INT)` and `DATEPART(weekday)` on its own, and it **warned (EWI `SSC-FDM-TS0191`) on 2 of the 4 that differ**: the case-insensitive comparisons that count 24 shipped orders instead of 72 and 4 VIP customers instead of 12. **The other 2 had no warning** (a case-insensitive `TOP 5` sort and an integer `AVG`): only the equivalence check caught them.

For comparison, the same suite checks two AI_COMPLETE prompts (claude-haiku-5-5, temperature 0): a **literal** prompt ran 11 of 12 and matched 7 (the same 4 misses as AIM, plus `DATEPART`, which did not run), and a **behavior-aware** prompt that names every SQL Server default to preserve matched 12 of 12. That prompt was written knowing the traps in this set, so treat it as a ceiling, not a benchmark.

Tech story in one sentence: **AIM converts the code and its EWIs land in a table; one Snowflake Scripting procedure runs each conversion next to a reference query and diffs them with a symmetric EXCEPT; a dynamic table keeps the score per strategy.**

All data is synthetic (fictional "Northwind Parts"). The 8 behavior traps are SQL Server defaults: case-insensitive collation (compare and sort), trailing-space-insensitive `=` and `LEN`, integer division, integer `AVG`, `CAST(... AS INT)` truncation, and `DATEFIRST 7`. 4 routines are controls with no trap.

AIM (SnowConvert AI in Cortex Code) is in preview.

![Migration equivalence: AIM converts the SQL, the suite proves the answer demo](migration-equivalence.gif)

## Contents

- [Architecture](#architecture)
- [Platform features used](#platform-features-used)
- [Convert with AIM yourself](#convert-with-aim-yourself)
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
    SRC[("aim/source.sql<br/>T-SQL DDL + 12 routines")] --> AIM[("AIM / SnowConvert AI<br/>scai, deterministic")]
    AIM --> CV[("CONVERSIONS<br/>AIM + 2 AI prompts")]
    AIM --> EW[("AIM_EWIS<br/>AIM's warnings")]
    LR[("LEGACY_ROUTINES<br/>12 T-SQL queries + reference")] --> AI(["AI_COMPLETE<br/>claude-haiku-5-5, 2 prompts, comparison"])
    AI --> CV
    CV --> G["IS_SAFE_SELECT<br/>UDF guard"]
    G --> CK["CHECK_EQUIVALENCE<br/>procedure: symmetric EXCEPT"]
    D[("ORDERS + CUSTOMERS<br/>synthetic data")] --> CK
    CK --> SB["SCOREBOARD<br/>dynamic table"]
    SB --> APP["Next.js app<br/>local"]
    EW --> APP
    APP <--> AI
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AIM,CV,D,EW,LR,SRC table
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
| Convert T-SQL | AIM / SnowConvert AI CLI (`scai code convert -l SqlServer`), deterministic, with the source DDL so it can resolve types | AI_COMPLETE alone | The product Snowflake built for this job; it reports what it could not map as EWIs (`SSC-` comments) instead of guessing silently | [sql-server](https://docs.snowflake.com/en/migrations/snowconvert-docs/general/getting-started/running-snowconvert/supported-languages/sql-server) |
| Comparison conversions | AI_COMPLETE with structured outputs (type literal `OBJECT(snowflake_sql STRING)`), 2 prompts | None | Shows the same suite grades any converter; output is free-form SQL, which no task-specific AI function returns | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Decide "same answer" | Plain SQL: row count + symmetric EXCEPT in a Snowflake Scripting procedure | An AI judge | Deterministic; a model must never grade equivalence | Snowflake Scripting EXECUTE IMMEDIATE / RESULTSET |
| Run untrusted SQL safely | SQL UDF guard `IS_SAFE_SELECT` (one SELECT/WITH, no write keywords, no 3-part names) + subquery wrap | None | Fewest moving parts | CREATE FUNCTION (SQL UDF) |
| Keep the score current (supporting cast) | Dynamic table `SCOREBOARD` (TARGET_LAG 1 minute) | A view | Re-runs refresh the scoreboard without extra code; the app reads it | [dynamic-tables-about](https://docs.snowflake.com/en/user-guide/dynamic-tables-about) |
| Serve the UI | Local Next.js app (Stage Kit), never deployed | Streamlit | House design for these demos | n/a |

## Convert with AIM yourself
`aim/source.sql` is the input: the two tables' T-SQL DDL followed by the 12 routines. Give AIM the DDL: without it, AIM marks every routine `SSC-FDM-0007` (missing dependent objects) and skips type-driven fixes such as integer division and `LEN`/`RTRIM`.
```bash
scai code convert -l SqlServer --input aim/ --output aim/out    # or ask Cortex Code to convert aim/source.sql with AIM
cat aim/out/source.sql "aim/out/UDF Helpers/DATETIME_FUNCTIONS_UDF.sql" > aim/converted.sql
python3 aim/load_aim.py                                         # rewrites sql/05_aim.sql
snow sql -f sql/05_aim.sql
```
`aim/load_aim.py` changes only schema names (drops `dbo.`; creates AIM's `DATE_PART_WEEK_DAY_UDF` helper in this schema instead of `AIM_DB.PUBLIC`) and moves each `SSC-` EWI comment into `AIM_EWIS`. Everything else is AIM's SQL, unedited. The committed output is from SnowConvert AI 2.56. Its console also reported "Code Conversion completed with 2 error(s)"; the run's logs were not kept, and the converted SQL carries no markers beyond the 4 EWIs.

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
| 3 | `sql/03_convert_and_check.sql` | Creates CONVERT_ROUTINES and runs it for the comparison: 24 AI_COMPLETE calls (12 routines x 2 prompts), then the reference self-check, the suite and a scoreboard refresh. Keeps AIM's rows |
| 4 | `sql/04_live_convert.sql` | Creates the live CONVERT_AND_CHECK procedure, the AIM_EWIS table and the ROUTINE_VERDICTS view; its smoke test makes 1 AI_COMPLETE call |
| 5 | `sql/05_aim.sql` | Loads AIM's 12 conversions as strategy AIM, its 4 EWIs into AIM_EWIS and its DATE_PART_WEEK_DAY_UDF helper, then runs the suite (0 model calls). Generated from aim/converted.sql by aim/load_aim.py |

```bash
cd migration-equivalence
snow sql -f sql/01_schema_and_seed.sql
snow sql -f sql/02_guard_and_suite.sql
snow sql -f sql/03_convert_and_check.sql
snow sql -f sql/04_live_convert.sql
snow sql -f sql/05_aim.sql
```

Run 01 to 05 in order. AI_COMPLETE output can vary between runs; AIM's output is committed in aim/converted.sql, so its numbers are fixed. To re-run AIM yourself, see the demo README's "Convert with AIM yourself".

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 6/6 passed
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npm ci && npx vitest run    # 45 tests pass
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Open the app: the outcome reads 4 of 12 AIM conversions run and give a different answer. AIM warned (SSC-FDM-TS0191) on 2 of those 4; the other 2 had no warning. Click any underlined number for the SQL behind it.
2. On Every routine, AIM is selected. Click R02 Shipped order count: the SSC-FDM-TS0191 badge, and the before/after slider shows status = 'shipped' kept as is; SQL Server compares case-insensitively, so it counts 24 orders instead of 72.
3. Click R03 First five customers alphabetically: no warning, and still 10 rows differ, because SQL Server sorts ignoring case. Only the check caught it.
4. Switch to the two AI prompts to compare: literal matches 7 of 12, behavior-aware 12 of 12, from the stored conversions with no model calls.
5. On What does your migration dashboard call done, click Queries converted (AIM 12 of 12), Queries that run (12 of 12) and Queries with the same answer (8 of 12).
6. On Compare an AI prompt, live, keep R09 VIP customer count, pick a prompt and click Translate + check: one AI_COMPLETE call and the check stream into the trace.
7. On How it works, follow LEGACY_ROUTINES to AIM, AIM_EWIS, CONVERSIONS, IS_SAFE_SELECT, CHECK_EQUIVALENCE and the SCOREBOARD dynamic table; press A for the architecture.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.MIGRATION_EQUIVALENCE CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
