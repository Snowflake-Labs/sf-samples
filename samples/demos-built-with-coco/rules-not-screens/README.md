# Rules, not screens

## Overview

**Give the AI your business rules, not just your tables.** The same model (claude-haiku-4-5, temperature 0) answers 8 revenue questions at a fictional retailer by writing SQL, twice: once seeing only the raw `ORDERS` columns, once seeing the semantic view `REVENUE_RULES` that holds the business definitions. Plain SQL grades both against an answer key.

![Rules, not screens demo](rules-not-screens.gif)

**Measured:** raw table only **4/8** correct; semantic view **8/8** correct. The four misses are exactly the business rules a column list cannot carry: region means *billing* region, cancelled orders never count, "active" means a completed order in the last 90 days, refund rate is refunded / (complete + refunded).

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

## Architecture


```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    O[("ORDERS<br/>300 synthetic orders")] --> SV["REVENUE_RULES<br/>semantic view: the rules"]
    SV --> AI(["AI_COMPLETE<br/>claude-haiku-4-5 writes SQL"])
    O -.-> AI
    AI --> G["IS_SAFE_SELECT<br/>UDF guard"]
    G --> AT[("ATTEMPTS<br/>graded vs ANSWER_KEY")]
    AT --> SB["SCOREBOARD<br/>dynamic table"]
    SB --> APP["Next.js app<br/>local"]
    APP <--> AI
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AT,O table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class G,SB,SV logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Store business rules | Semantic view `REVENUE_RULES` (metrics, dimensions, comments) | Views per metric; a docs page in the prompt | Snowflake's object built for governed definitions; queried with standard SQL `AGG(metric)` | [create-semantic-view](https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view) , [querying](https://docs.snowflake.com/en/user-guide/views-semantic/querying) |
| Write SQL from a question | `AI_COMPLETE` (claude-haiku-4-5, temperature 0, max_tokens 400) | Cortex Analyst REST API | Free-form SQL generation is AI_COMPLETE's job; using the same call for both arms keeps the comparison fair (only the context differs). Cortex Analyst would be the production choice for the semantic arm | [ai_complete-single-string](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-single-string) |
| Grade answers | Plain SQL (`ABS(result - answer)`) in `RUN_EVAL` | An LLM judge | Exact numeric answers are deterministic; no model needed | (SQL) |
| Guard generated SQL | SQL UDF `IS_SAFE_SELECT` + owner's-rights procedure | None | One read-only SELECT only | (SQL) |
| Supporting cast: keep the score current | Dynamic table `SCOREBOARD` (TARGET_LAG 1 minute) | A plain view | Refreshes after every eval run; the app reads one small table | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| UI | Local Next.js app (Stage Kit), SAR SDK for server-side queries | Streamlit | House design; never deployed | - |

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`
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

From `samples/demos-built-with-coco/rules-not-screens`, run each file in order. Everything lands in the `COCO_DEMOS.RULES_NOT_SCREENS` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_seed.sql` | Creates the schema, 300 synthetic ORDERS, 8 BUSINESS_QUESTIONS and the ANSWER_KEY table |
| 2 | `sql/02_rules_and_eval.sql` | Fills ANSWER_KEY in plain SQL; creates the REVENUE_RULES semantic view, the IS_SAFE_SELECT guard, the ASK and RUN_EVAL procedures, ATTEMPTS, LATEST_ATTEMPTS and the SCOREBOARD dynamic table (0 model calls) |

```bash
cd rules-not-screens
snow sql -f sql/01_seed.sql
snow sql -f sql/02_rules_and_eval.sql
```

### 5. Run the workload

```bash
snow sql -q "CALL COCO_DEMOS.RULES_NOT_SCREENS.RUN_EVAL('RAW_TABLE')"
snow sql -q "CALL COCO_DEMOS.RULES_NOT_SCREENS.RUN_EVAL('SEMANTIC_VIEW')"
```

Each run asks claude-haiku-4-5 (temperature 0) to write SQL for the 8 questions, runs it through the guard and grades it against ANSWER_KEY: 16 AI_COMPLETE calls in total. Generated SQL can vary between runs.

### 6. Verify with the tests

```bash
snow sql -f tests/sql/01_tests.sql    # 9 rows, all PASS
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npm ci && npx vitest run    # 42 tests pass
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. Open the app: the outcome reads 4 of 8 wrong with the raw table only, 8 of 8 right with the semantic view. Click 8 of 8 to see the scoreboard SQL and the grading rule.
2. On Every question, switch between Raw table only and Semantic view; the bars show 4 right / 4 wrong vs 8 right / 0 wrong, from the 16 stored attempts with no model calls.
3. Click How many orders did the NA region place? and drag the before/after slider: the raw SQL counted cancelled orders and shipping regions (119); the semantic SQL is SELECT AGG(order_count) ... WHERE region = 'NA' (66, the answer key).
4. On Ask your own question, keep the sample (EMEA orders) and click Ask both: two live AI_COMPLETE calls stream into the trace; in a test run the raw version answered 103 and the semantic version 81.
5. On How it works, follow ORDERS to REVENUE_RULES to AI_COMPLETE to the guard, ATTEMPTS and the SCOREBOARD dynamic table; press A for the architecture.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.RULES_NOT_SCREENS CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
