# Failure step finder

## Overview

When an agent run fails, the error shows up at the end, but the mistake usually happened earlier. 30 synthetic failed agent runs (7 steps each, 5 failure kinds, root-cause step labeled) are stored as rows. One `INSERT...SELECT` per judge calls **AI_COMPLETE** with a `TYPE OBJECT(step, kind, reason)` schema on every transcript, and a **dynamic table** grades each verdict against the label in plain SQL.

Measured:

| Judge | Root-cause step, exact | Within one step | Failure kind right | Tokens in / out |
| --- | --- | --- | --- | --- |
| Blame the last step (plain SQL) | 6/30 | 12/30 | n/a | 0 |
| claude-haiku-4-5 | 24/30 | 29/30 | 29/30 | 30,772 / 3,020 |
| claude-opus-4-5 | 29/30 | 29/30 | 29/30 | 30,772 / 3,076 |

The small judge's misses are a pattern, not noise: in 5 of 6 "ignored error" runs it blamed the tool's error result (step 5) instead of the agent's next step that claimed the refund went through (step 6), even though the prompt says tool results are never the root cause. Run 20 is a seed ambiguity: its SQL filters `segment = 'EUR'`, and both judges blamed that step instead of the labeled made-up answer; it is left as labeled.

![Failure step finder demo](failure-step-finder.gif)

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
    S[("RUN_STEP<br/>30 failed runs x 7 steps")] --> T["RUN_TRANSCRIPT view<br/>numbered steps"]
    T --> J["FIND_FAILURE_STEP_SMALL / _LARGE UDF<br/>judge prompt + JSON schema"]
    J --> AI(["AI_COMPLETE<br/>claude-haiku-4-5, claude-opus-4-5"])
    AI --> V[("STEP_VERDICT<br/>RUN_JUDGES procedure: 90 verdicts")]
    F[("FAILED_RUN<br/>labeled root-cause step")] --> SB
    V --> SB["JUDGE_SCOREBOARD dynamic table<br/>graded in SQL"]
    SB --> APP["Next.js app<br/>scoreboard, drill-down, try it"]
    J -.->|live, max 2 per click| APP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class F,S,V table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class J,SB,T logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Store the trace | Tables + `RUN_TRANSCRIPT` view (LISTAGG WITHIN GROUP) | Event table with OTel spans | Seven-step synthetic runs; a plain table keeps the demo to one idea | [listagg](https://docs.snowflake.com/en/sql-reference/functions/listagg) |
| Call a model | AI_COMPLETE structured outputs in SQL UDFs, `show_details => TRUE` | AI_CLASSIFY (labels only), Cortex REST API | Output is a step number + kind + reason, and the demo compares two named models; show_details returns real token counts | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Grade | Plain SQL (exact step match) | A model grader | Deterministic: the label is a number | n/a |
| Keep results current (supporting cast) | `JUDGE_SCOREBOARD` dynamic table, TARGET_LAG 1 minute | A view, a task | Re-running RUN_JUDGES or a new judge refreshes the board with no extra code | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| UI | Local Next.js app, never deployed | Streamlit | Interactive recording; server routes only, bound parameters | snowflake-apps skill (local run only) |

Best practices applied: temperature 0 and `max_tokens` 300 per judge call; the smallest model is the one under test; X-Small warehouse; 60 model calls for the eval; the app caps live calls at 2 per click and input at 4,000 characters / 12 steps.
Not used: `openai-gpt-6.3-astra` (public preview, Dec 11) returned NULL from AI_COMPLETE in this account, so it could not be a third judge.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`, `claude-opus-4-5`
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

From `samples/demos-built-with-coco/failure-step-finder`, run each file in order. Everything lands in the `COCO_DEMOS.FAILURE_STEP_FINDER` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Schema, FAILED_RUN and RUN_STEP tables, the RUN_TRANSCRIPT view, JUDGE_PROMPT and the two judge UDFs FIND_FAILURE_STEP_SMALL / FIND_FAILURE_STEP_LARGE (AI_COMPLETE with a JSON schema); no AI calls at create time |
| 2 | `sql/02_seed.sql` | 30 synthetic failed runs (6 per failure kind) with 210 steps and the labeled root-cause step; generated by gen_seed.py; no AI calls |
| 3 | `sql/03_judge.sql` | STEP_VERDICT table, the JUDGE_SCOREBOARD dynamic table and the RUN_JUDGES procedure; no AI calls until RUN_JUDGES is called |

```bash
cd failure-step-finder
snow sql --enable-templating NONE -f sql/01_schema.sql
snow sql --enable-templating NONE -f sql/02_seed.sql
snow sql --enable-templating NONE -f sql/03_judge.sql
```

### 5. Run the workload

```bash
CALL COCO_DEMOS.FAILURE_STEP_FINDER.RUN_JUDGES();
```

Writes 90 verdicts: 30 from the last-step baseline (plain SQL) and 60 AI_COMPLETE calls (30 per model judge). The app then calls the judge UDFs live: at most 2 model calls per click.

### 6. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # 7 tests, each prints PASS (test 07 makes 1 live model call)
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

1. Open Scoreboard: blaming the last step finds the root cause in 6 of 30 failed runs; the small judge (claude-haiku-4-5) finds 24 and the large judge (claude-opus-4-5) 29.
2. Tick Count a verdict one step off: the small judge rises to 29 of 30, so its misses are near-misses.
3. Open Failed runs, filter to Ignored error and click Refund order A-1042: step 6 claims the refund went through right after a gateway timeout; the large judge marks step 6, the small judge step 5, the baseline step 7.
4. Open Try it, pick a sample trace or paste your own (one step per line), and click Find the failure step: both judges answer side by side with step, failure kind, reason, seconds and tokens.
5. Turn on Show me the code to see the judge UDF call that ran, with the transcript filled in.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.FAILURE_STEP_FINDER CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
