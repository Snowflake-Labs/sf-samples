# General agent first

## Overview

Start a new kind of work with one general model call over governed data, and build a purpose-built step only where graded tests prove it wins.
24 synthetic work items in 4 jobs (6 each), each with a gold answer, are answered two ways and graded in plain SQL:

| Job | General: one AI_COMPLETE call | Bespoke step | Verdict |
| --- | --- | --- | --- |
| Ticket triage | 6/6 | AI_CLASSIFY 4/6 | keep general |
| Invoice totals | 6/6 | AI_EXTRACT 6/6 | keep general |
| Refund policy | 6/6 | AI_FILTER 6/6 | keep general |
| Order math | 0/6 | ORDER_TOTAL SQL UDF 6/6, 0 model calls | build the bespoke step |

Three of four jobs need no bespoke step; the one that does is deterministic arithmetic, where plain SQL is exact and the model was wrong on all 6 orders. The idea comes from a study across 20 non-coding benchmarks in which a general coding agent matched or beat purpose-built agents on most of them.

![General agent first demo](general-agent-first.gif)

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
    WI[("WORK_ITEM<br/>24 cases + gold answers")] --> RS["RUN_STRATEGY procedure<br/>one INSERT...SELECT per job"]
    RS --> GC(["AI_COMPLETE<br/>general: same prompt for every job"])
    RS --> BS(["AI_CLASSIFY / AI_EXTRACT / AI_FILTER<br/>bespoke step per job"])
    RS --> OT["ORDER_TOTAL UDF<br/>bespoke math, 0 model calls"]
    GC --> AT[("ATTEMPT<br/>48 stored answers")]
    BS --> AT
    OT --> AT
    AT --> GA["GRADED_ATTEMPT view<br/>plain-SQL grade vs gold"]
    GA --> SB["VERTICAL_SCOREBOARD dynamic table<br/>1 row per job"]
    SB --> PV["PROMOTION_VERDICT UDF<br/>build only on a proven win"]
    PV --> APP["Next.js app<br/>local"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class BS,GC ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AT,WI table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class GA,OT,PV,RS,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| General strategy | AI_COMPLETE (claude-haiku-4-5) with structured output | Cortex Agent; Cortex REST API | One generic instruction per job is the "general agent" under test; structured output returns just the answer. A free-form generalist is the one place AI_COMPLETE is the right function | AI_COMPLETE structured outputs release note |
| Label a ticket | AI_CLASSIFY | AI_COMPLETE prompt | Task-specific function built for labels | AI_CLASSIFY reference |
| Total from an invoice | AI_EXTRACT | AI_COMPLETE prompt | Task-specific extraction (GA accuracy update Dec 2026) | AI_EXTRACT release notes |
| Yes/no policy check | AI_FILTER | AI_CLASSIFY with 2 labels | Built for boolean judgments | AI_FILTER reference |
| Order math | SQL UDF `ORDER_TOTAL` (REDUCE over lines) | a model | Deterministic: SQL is exact, free and needs no model | SQL UDFs |
| Grade | View `GRADED_ATTEMPT` | LLM judge | Gold answers are exact, so plain SQL grades | n/a |
| Keep the score current (supporting cast) | Dynamic table `VERTICAL_SCOREBOARD` (1 minute lag) | view; stream + task | Scoreboard refreshes after every re-run with no job to schedule | Dynamic tables best practices |
| Promotion rule | SQL UDF `PROMOTION_VERDICT` | app-only logic | One rule shared by SQL and the app (mirrored and unit-tested) | n/a |
| UI | Local Next.js (Stage Kit), never deployed | Streamlit | House demo UI for recording | n/a |

AI functions are used on 24 rows (stored run: 42 model calls). Cross-region inference was already enabled in the account for claude-haiku-4-5.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5 (AI_COMPLETE, the general strategy)`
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

From `samples/demos-built-with-coco/general-agent-first`, run each file in order. Everything lands in the `COCO_DEMOS.GENERAL_AGENT_FIRST` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_seed.sql` | Creates the schema, 4 job instructions and 24 synthetic work items (6 tickets, 6 invoices, 6 refund requests, 6 orders) with gold answers (0 model calls) |
| 2 | `sql/02_grading.sql` | Creates NORMALIZE_ANSWER, the ORDER_TOTAL and PROMOTION_VERDICT UDFs and the GRADED_ATTEMPT view (0 model calls) |
| 3 | `sql/03_run_strategy.sql` | Creates the RUN_STRATEGY procedure and the VERTICAL_SCOREBOARD dynamic table (0 model calls) |

```bash
cd general-agent-first
snow sql -f sql/01_schema_and_seed.sql
snow sql -f sql/02_grading.sql
snow sql -f sql/03_run_strategy.sql
```

### 5. Run the workload

```bash
snow sql -q "CALL COCO_DEMOS.GENERAL_AGENT_FIRST.RUN_STRATEGY('stored','BESPOKE')"
snow sql -q "CALL COCO_DEMOS.GENERAL_AGENT_FIRST.RUN_STRATEGY('stored','GENERAL')"
snow sql -q "ALTER DYNAMIC TABLE COCO_DEMOS.GENERAL_AGENT_FIRST.VERTICAL_SCOREBOARD REFRESH"
```

BESPOKE makes 18 model calls (AI_CLASSIFY, AI_EXTRACT, AI_FILTER on 6 rows each) and 0 for order math; GENERAL makes 24 AI_COMPLETE calls. 48 ATTEMPT rows in total.

### 6. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # sql tests: 5/5
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npx vitest run    # 50 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the stored run: 3 of 4 jobs need no bespoke step. The general call was right on 18 of 24 cases, the purpose-built steps on 22 of 24; click any number for the scoreboard SQL.
2. Where bespoke earns it: click Ticket triage (general 6/6, AI_CLASSIFY 4/6) and Order math (general 0/6, the ORDER_TOTAL SQL UDF 6/6 with 0 model calls) to see each answer next to the gold answer.
3. Set the bar: drag min_gain from 1 to 7 and the build list goes from order math only to nothing.
4. Try your own case: pick a job, edit the sample and run it both ways; the trace shows the AI_COMPLETE call, the bespoke step and 2 ATTEMPT rows written. Reset live attempts removes only those rows.
5. How it works shows every object; press A for the architecture overlay.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.GENERAL_AGENT_FIRST CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
