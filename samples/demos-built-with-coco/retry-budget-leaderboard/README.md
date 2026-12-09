# Retry Budget Leaderboard

## Overview

**Does trying again beat a bigger model?** 3 models x 14 code-output tasks x 5 tries = 210 AI_COMPLETE calls, graded by exact match in SQL, with real token counts from `show_details`.

**Tech story in one sentence:** one INSERT...SELECT runs every attempt with AI_COMPLETE, a SQL UDF grades it exactly, and a dynamic table turns it into pass@k for k = 1..5.

![Retry Budget Leaderboard demo](retry-budget-leaderboard.gif)

## Contents

- [Result](#result)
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

## Result
| Model | pass@1 | pass@5 | Tokens for 1 try | Tokens for 5 tries |
|---|---|---|---|---|
| claude-haiku-4-5 | 6/14 | 7/14 | 925 | 4,631 |
| llama3.1-70b | 2/14 | 3/14 | 891 | 4,376 |
| llama3.1-8b | 0/14 | 1/14 | 876 | 4,313 |

Five tries added exactly one solved task per model, cost about 5x the tokens, and did not change the ranking. claude-haiku-4-5 on its first try (6/14, 925 tokens) beat llama3.1-70b with five tries (3/14, 4,376 tokens).
Caveats: 14 synthetic tasks, one run, temperature 0.8; tasks are output-prediction puzzles, not repository-scale coding tasks; retries are independent re-samples with no feedback between tries.

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    CT[("CODING_TASK<br/>14 tasks")] --> AI(["AI_COMPLETE, show_details<br/>3 models x 5 tries"])
    AI --> MA[("MODEL_ATTEMPT<br/>210 rows")]
    MA --> AG["ATTEMPT_GRADE<br/>NORMALIZE_ANSWER UDF"]
    AG --> LB["RETRY_LEADERBOARD<br/>dynamic table, pass@k"]
    LB --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class CT,MA table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class AG,LB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs page followed |
|---|---|---|---|---|
| Call a model | AI_COMPLETE with show_details, temperature 0.8, max_tokens 200 | AI_CLASSIFY / AI_EXTRACT; Cortex REST Complete API | Output is free-form program output, no task function fits; show_details gives real token usage; set-based SQL over rows | [ai_complete-single-string](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-single-string) |
| Grade | SQL UDF NORMALIZE_ANSWER + exact match | AI_FILTER judge, AI_COMPLETE judge | Exact answers are deterministic: plain SQL, no model | [udf-sql-introduction](https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-introduction) |
| Keep scoreboard current (supporting cast) | Dynamic table RETRY_LEADERBOARD, TARGET_LAG 1 minute | View; stream + task | Declarative, refreshes when attempts are added; FULL refresh mode chosen by Snowflake for this query | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Serve the UI | Local Next.js (App SDK snowflake.query, bound parameters) | Streamlit | Interactive recording; never deployed | snowflake-apps skill template |

Model as literal: AI_COMPLETE requires the model argument as a string literal, so the app inlines only allow-listed model names and binds everything else.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`, `llama3.1-70b`, `llama3.1-8b`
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

From `samples/demos-built-with-coco/retry-budget-leaderboard`, run each file in order. Everything lands in the `COCO_DEMOS.RETRY_BUDGET_LEADERBOARD` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Schema, the CODING_TASK and MODEL_ATTEMPT tables and the NORMALIZE_ANSWER function |
| 2 | `sql/02_seed_tasks.sql` | 14 output-prediction tasks; expected outputs were computed by running each snippet (`src/tasks.py`) |
| 3 | `sql/03_run_attempts.sql` | 3 models x 14 tasks x 5 attempts = 210 AI_COMPLETE calls at temperature 0.8 (takes a few minutes) |
| 4 | `sql/04_grade_and_leaderboard.sql` | Deterministic grading views and the RETRY_LEADERBOARD dynamic table |

```bash
cd retry-budget-leaderboard
snow sql -f sql/01_schema.sql
snow sql -f sql/02_seed_tasks.sql
snow sql -f sql/03_run_attempts.sql
snow sql -f sql/04_grade_and_leaderboard.sql
```

### 5. Verify with the tests

```bash
bash run_tests.sh    # 4 tests, each prints PASS
python3 -m pytest tests/python    # Python unit tests
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run __tests__/api    # 8 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. At pass@1 the leaderboard shows claude-haiku-4-5 at 6/14, llama3.1-70b at 2/14 and llama3.1-8b at 0/14. **Show me the code** shows a 4-line SELECT on the dynamic table.
2. Drag the k slider to 5: each model solves one more task, tokens grow about 5x, and the ranking does not change.
3. Click llama3.1-70b to see every try: T07 passes on tries 1, 3 and 4 and fails on 2 and 5 (sampling luck); T13 passes once.
4. In **Try it live**, run T01 with claude-haiku-4-5 for 5 tries. Results vary at temperature 0.8, so your tries will differ from the stored run. The bound AI_COMPLETE statement is shown.
5. Open **How it works** for the five-box diagram: one INSERT...SELECT, one UDF, one dynamic table.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.RETRY_BUDGET_LEADERBOARD CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
