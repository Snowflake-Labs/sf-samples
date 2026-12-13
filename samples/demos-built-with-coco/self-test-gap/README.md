# Self-Test Gap

## Overview

Three models each wrote a Python `solve()` function *and its own unit tests* for 12 small coding tasks (36 attempts). A hidden answer key the builders never saw (79 test cases, computed from reference solutions) then graded the same code. **The builders' own tests made the wrong ship call on 13 of 36 attempts:** 12 correct solutions were blocked by wrong self-tests (bad expected values, malformed args) and 1 buggy solution passed its own tests. Only 12/36 attempts passed their own tests; 23/36 passed the hidden key.

Tech story in one sentence: **one INSERT...SELECT with AI_COMPLETE structured outputs writes code + tests; one dynamic table grades every attempt twice with a Python UDF and lets only the hidden key decide what ships.**

All data is synthetic (task specs written for this demo). Results are from one run at temperature 0; re-running AI_COMPLETE can change individual cells.

| Builder | Own tests pass | Hidden key pass | False green | False red |
|---|---|---|---|---|
| claude-haiku-4-5 | 8/12 | 11/12 | 0 | 3 |
| llama3.3-70b | 3/12 | 7/12 | 1 | 5 |
| llama3.1-8b | 1/12 | 5/12 | 0 | 4 |

![Self-Test Gap demo](self-test-gap.gif)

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
    T[("CODING_TASKS<br/>spec + hidden answer key")] --> A(["AI_COMPLETE<br/>writes solve() + own tests"])
    A --> AT[("ATTEMPTS<br/>code + self tests")]
    AT --> R["RUN_TESTS<br/>Python UDF, run twice"]
    T --> R
    R --> G["ACCEPTANCE_GATE<br/>dynamic table: ships iff hidden key passes"]
    G --> S["GAP_SCOREBOARD<br/>view"]
    S --> UI["Next.js app<br/>local demo UI"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class A ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AT,T table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class G,R,S logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class UI app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Call a model (write code + tests) | AI_COMPLETE with structured outputs (type literal) | AI_EXTRACT, Cortex REST inference API | Free-form code generation plus a typed test array; no task-specific function writes code. Set-based over 12 rows, so SQL beats REST | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Grade (deterministic) | Python UDF `RUN_TESTS` | AI_FILTER / AI_COMPLETE as judge | Grading exact answers is deterministic: plain code, no model call | [udf-python-introduction](https://docs.snowflake.com/en/developer-guide/udf/python/udf-python-introduction) |
| Keep results current (supporting cast) | Dynamic table `ACCEPTANCE_GATE` (TARGET_LAG 1 hour, REFRESH_MODE FULL, manual REFRESH after writes) | View, stream + task | Declarative: new attempts are graded on refresh with no orchestration; FULL because the UDF is non-incremental | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Serve the UI | Local Next.js app (snowflake-apps template, never deployed) | Streamlit | Interactive recording surface | snowflake-apps skill |

Supporting cast: the `ACCEPTANCE_GATE` dynamic table is the gate itself: remove it and nothing decides what ships.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`, `llama3.3-70b`, `llama3.1-8b`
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

From `samples/demos-built-with-coco/self-test-gap`, run each file in order. Everything lands in the `COCO_DEMOS.SELF_TEST_GAP` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_tables.sql` | Schema plus the CODING_TASKS and ATTEMPTS tables |
| 2 | `sql/02_seed_tasks.sql` | 12 coding tasks with 79 hidden answer-key tests (generated by src/seed_tasks.py from reference solutions) |
| 3 | `sql/03_run_tests_udf.sql` | RUN_TESTS Python UDF that runs model-written solve() against a test list |
| 4 | `sql/04_write_attempts.sql` | One INSERT...SELECT with AI_COMPLETE structured outputs: 36 calls (12 tasks x 3 builders) write code and self tests |
| 5 | `sql/05_gate_and_scoreboard.sql` | ACCEPTANCE_GATE dynamic table (grades each attempt on its own tests and on the hidden key) and the GAP_SCOREBOARD view |

```bash
cd self-test-gap
snow sql -f sql/01_schema_and_tables.sql
snow sql -f sql/02_seed_tasks.sql
snow sql -f sql/03_run_tests_udf.sql
snow sql -f sql/04_write_attempts.sql
snow sql -f sql/05_gate_and_scoreboard.sql
```

Results come from one run at temperature 0; re-running 04 can change individual cells.

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 7 tests, each prints PASS
python3 -m pytest -q tests/python    # Python unit tests
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 9 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. The headline reads: their own tests made the wrong ship call on 13 of 36 attempts (12/36 pass their own tests, 23/36 pass the hidden key).
2. Flip the what-if toggle from Builder's own tests to Hidden answer key: shipped goes from 12 (1 broken, 12 correct solutions blocked) to 23 (0 broken).
3. Click the red slugify / llama3.3-70b cell: 5/5 on its own tests, 5/6 on the hidden key, and the drill-down shows the case its tests never tried.
4. Click tiered_price / claude-haiku-4-5: the code passes 8/8 hidden tests, but its own test expects 60 units to cost 250 instead of 240.
5. In Try it, pick a task and builder, edit the spec and click Write code + tests: one AI_COMPLETE call returns code, both verdicts and SHIP or BLOCK; Show me the code prints the statement.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.SELF_TEST_GAP CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
