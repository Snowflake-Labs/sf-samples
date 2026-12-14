# Batched Decisions

## Overview

24 synthetic support tickets each need 8 yes/no routing decisions. The demo answers them two ways and grades both in plain SQL against hand-written gold answers:

- **Per question:** one AI_FILTER call per (ticket, question) = 192 calls. Result: 188/192 correct, 7.8 s wall clock.
- **Batched:** one AI_COMPLETE structured-output call per ticket (JSON schema of 8 booleans, claude-haiku-4-5, temperature 0) = 24 calls. Result: 186/192 correct, 8.9 s, 22,149 prompt + 3,744 completion tokens (show_details).

A policy layer (POLICY_RULES + ROUTED_TICKETS dynamic table) turns stored decisions into one queue per ticket; changing a rule re-routes with 0 model calls.

![Batched Decisions demo](batched-decisions.gif)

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
    TK[("TICKETS<br/>24 tickets")] --> AF(["AI_FILTER<br/>1 call per question: 192"])
    DQ[("DECISION_QUESTIONS<br/>8 yes/no questions")] --> AF
    TK --> AC(["AI_COMPLETE<br/>1 call per ticket, JSON schema: 24"])
    DQ --> AC
    AF --> SD[("SINGLE_DECISIONS<br/>192 answers")]
    AC --> BC[("BATCHED_CALLS<br/>24 JSON responses")]
    BC --> BD["BATCHED_DECISIONS<br/>view, 1 row per answer"]
    BD --> RT["ROUTED_TICKETS<br/>dynamic table, first matching rule"]
    PR[("POLICY_RULES<br/>question → queue, by priority")] --> RT
    SD --> SB["DECISION_SCOREBOARD<br/>view, graded vs gold"]
    BD --> SB
    GA[("GOLD_ANSWERS<br/>192 hand-written")] --> SB
    RT --> APP["Local Next.js app"]
    SB --> APP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AC,AF ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class BC,DQ,GA,PR,SD,TK table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class BD,RT,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs |
| --- | --- | --- | --- | --- |
| Per-question decision | AI_FILTER | AI_CLASSIFY, AI_COMPLETE | Task-specific yes/no function | [ai_filter](https://docs.snowflake.com/en/sql-reference/functions/ai_filter) |
| Batched decisions | AI_COMPLETE structured outputs | AI_CLASSIFY multi-label, AI_EXTRACT | Only option returning 8 typed booleans per call; why AI_COMPLETE: no task-specific function returns a multi-boolean object | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Grading | Plain SQL vs GOLD_ANSWERS | judge model | Deterministic | - |
| Routing policy (supporting cast) | Dynamic table ROUTED_TICKETS over POLICY_RULES | view, stream + task | Stays current, 0 AI calls per policy change | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Cost signal | show_details token usage + wall clock | usage views (lag) | Real numbers available now; no credit estimates shown | - |
| UI | Local Next.js app (not deployed) | Streamlit | Interactive recording UI | - |

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`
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

From `samples/demos-built-with-coco/batched-decisions`, run each file in order. Everything lands in the `COCO_DEMOS.BATCHED_DECISIONS` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_tables.sql` | Schema and the TICKETS, DECISION_QUESTIONS, GOLD_ANSWERS, POLICY_RULES, SINGLE_DECISIONS, BATCHED_CALLS and RUN_LOG tables |
| 2 | `sql/02_seed.sql` | 24 synthetic support tickets, 8 routing questions, 192 hand-written gold answers and 7 policy rules (generated by src/seed.py) |
| 3 | `sql/05_decisions_routing_scoreboard.sql` | BATCHED_DECISIONS view over the JSON answers, ROUTED_TICKETS dynamic table (first enabled rule by priority picks the queue, TARGET_LAG 1 minute) and DECISION_SCOREBOARD view graded against the gold answers |

```bash
cd batched-decisions
snow sql -f sql/01_schema_and_tables.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/05_decisions_routing_scoreboard.sql
```

Run `python3 src/seed.py` first to write `sql/02_seed.sql`. `sql/03_per_question_ai_filter.sql` and `sql/04_batched_ai_complete.sql` are run by the workload step below, which times them into RUN_LOG; do not run them directly as well.

### 5. Run the workload

```bash
python3 src/run_paths.py
```

Runs sql/03 (one AI_FILTER call per ticket and question: 192 calls) and sql/04 (one AI_COMPLETE call per ticket with a JSON schema for all 8 answers: 24 calls), and records each path's call count and wall clock in RUN_LOG.

### 6. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 7 tests, each prints PASS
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

1. The top cards show the stored run: AI_FILTER made 192 model calls and got 188 of 192 decisions right; AI_COMPLETE with all 8 questions in one call made 24 calls and got 186 of 192 right.
2. In **Every decision, both ways**, red cells are answers that disagree with the gold answer. Click ticket **T11** ("Our legal team needs your data processing agreement"): the batched call marked it legal = true, the one mistake that changes its queue.
3. In **What-if: change the policy, not the prompt**, untick **2. if legal → LEGAL**. The ROUTED_TICKETS dynamic table re-routes every ticket from the stored decisions: GENERAL goes from 5 to 7, with 0 model calls. Click **reset rules** to put it back.
4. In **Try it: your own ticket**, keep **Batched (1 call)** and click **Decide + route** on the sample ticket: one AI_COMPLETE call answers all 8 questions and routes it to SECURITY (about 2 seconds). Switch to **Per question** to compare up to 4 AI_FILTER calls.
5. **Show me the code** shows the statement that just ran; **How it works** shows the pipeline from TICKETS to DECISION_SCOREBOARD.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.BATCHED_DECISIONS CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
