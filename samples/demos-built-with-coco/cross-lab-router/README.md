# Cross-lab router: does routing pay once you count the router?

## Overview

Each request is sent to the cheapest Cortex model that can handle it: openai-gpt-5-nano for extraction and
classification, claude-haiku-4-5 for arithmetic, claude-sonnet-4-5 for reasoning. Two routers are compared against "always use
claude-sonnet-4-5" on 32 exact-answer tasks. Every credit comes from what Snowflake billed
(`SNOWFLAKE.ACCOUNT_USAGE.CORTEX_AI_FUNCTIONS_USAGE_HISTORY`, joined by each INSERT's query id). No rate card and no estimates.

![Cross-lab router: does routing pay once you count the router? demo](cross-lab-router.gif)

**Measured (run 1, 2026-12-05):**

| arm | pass | labels right | router credits | answer credits | billed total | vs frontier |
|---|---|---|---|---|---|---|
| ALWAYS_FRONTIER (claude-sonnet-4-5) | 32/32 | n/a | 0 | 0.003613 | 0.003613 | 1.00x |
| ROUTED (AI_CLASSIFY router) | 31/32 | 32/32 | 0.014044 | 0.001252 | 0.015296 | 4.23x |
| ROUTED_LEAN (gpt-5-nano label router) | 31/32 | 27/32 | 0.000290 | 0.000807 | 0.001097 | 0.30x |

Routed answers cost 65% less than always-frontier, but the AI_CLASSIFY router alone billed 92% of its arm, so it made the run
4.2x more expensive. A one-word label from openai-gpt-5-nano (JSON-schema enum) costs about 1/48 as much as AI_CLASSIFY. It
mislabeled 5 puzzles as arithmetic, and claude-haiku-4-5 still solved all 5, so the total came in 70% below always-frontier. Both routers missed
the same request (#16, a 2FA ticket that gpt-5-nano labeled "bug").

Tech story: *one label call picks the model, one AI_COMPLETE per model answers, and the real bill comes from usage history by query id, router included.*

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
    REQ[("ROUTING_REQUEST<br/>32 tasks")] --> R1(["AI_CLASSIFY router"])
    REQ --> R2(["Lean router<br/>AI_COMPLETE, openai-gpt-5-nano, enum"])
    R1 --> C1[("REQUEST_CLASSIFICATION")]
    R2 --> C2[("REQUEST_CLASSIFICATION_LEAN")]
    C1 --> POL[("ROUTE_POLICY<br/>label to model")]
    C2 --> POL
    POL --> ANS(["AI_COMPLETE, show_details<br/>one INSERT per model"])
    ANS --> ATT[("ATTEMPT<br/>table")]
    ATT --> GRADE["GRADE_ANSWER UDF<br/>GRADED_ATTEMPT view"]
    GRADE --> SCORE["ARM_SCOREBOARD<br/>dynamic table"]
    ATT --> AQ[("ARM_QUERY<br/>query ids")]
    AQ --> RCPT["ARM_CREDIT_RECEIPT<br/>joined to usage history"]
    SCORE --> APP["Local Next.js app"]
    RCPT --> APP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class ANS,R1,R2 ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AQ,ATT,C1,C2,POL,REQ table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class GRADE,RCPT,SCORE logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Label the request (router v1) | AI_CLASSIFY | AI_COMPLETE | task-specific function for a label; measured as the expensive part | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Label the request (router v2) | AI_COMPLETE structured outputs, openai-gpt-5-nano, enum schema | AI_CLASSIFY | chosen after AI_CLASSIFY billed 0.01404 credits for 32 labels; the enum keeps output a valid label | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Answer | AI_COMPLETE show_details (temperature 0, max_tokens 40; nano with defaults) | Cortex AI Gateway, Cortex REST Complete API | set-based over table rows, so SQL; real token counts per row | [ai_complete-single-string](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-single-string) |
| Grade | SQL UDF GRADE_ANSWER (exact match) | AI_FILTER judge | deterministic answers need no model | [udf-sql-introduction](https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-introduction) |
| Cost | CORTEX_AI_FUNCTIONS_USAGE_HISTORY joined by LAST_QUERY_ID | rate card, AI_COUNT_TOKENS | billed credits, ≤5 min lag | [ai-func-cost-management](https://docs.snowflake.com/en/user-guide/snowflake-cortex/ai-func-cost-management) |
| Supporting cast | Dynamic table ARM_SCOREBOARD (TARGET_LAG 1 minute, eval rows only) | view | keeps pass rate current when attempts are re-run | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| UI | local Next.js (snowflake-apps template) | Streamlit | for recording only, never deployed | snowflake-apps skill |

The Cortex AI Gateway endpoints would give per-request ids for app traffic. This demo's routing is set-based SQL, so the query id is the join key, and the gateway is not needed.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `openai-gpt-5-nano`, `claude-haiku-4-5`, `claude-sonnet-4-5`
- Read access to `SNOWFLAKE.ACCOUNT_USAGE` (for example the `GOVERNANCE_VIEWER` database role), used for the credit receipt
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

From `samples/demos-built-with-coco/cross-lab-router`, run each file in order. Everything lands in the `COCO_DEMOS.CROSS_LAB_ROUTER` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_seed.sql` | Schema, synthetic routing requests, the route policy and the deterministic grader |
| 2 | `sql/02_classify_and_answer.sql` | One set-based AI_CLASSIFY over all requests, then each arm answers with AI_COMPLETE |
| 3 | `sql/03_grade_score_receipt.sql` | Graded attempts, the ARM_SCOREBOARD dynamic table and the credit receipt |
| 4 | `sql/04_lean_router.sql` | The lean router: a one-word label from the smallest model |
| 5 | `sql/05_lean_answers_and_views.sql` | The lean arm's answers, and final versions of the scoreboard and receipt views |

```bash
cd cross-lab-router
snow sql -f sql/01_schema_seed.sql
snow sql -f sql/02_classify_and_answer.sql
snow sql -f sql/03_grade_score_receipt.sql
snow sql -f sql/04_lean_router.sql
snow sql -f sql/05_lean_answers_and_views.sql
```

Steps 2 to 5 make about 160 AI calls in total.

### 5. Run the workload

Wait about 5 minutes after the last step: `ACCOUNT_USAGE.CORTEX_AI_FUNCTIONS_USAGE_HISTORY` is not real-time, and the credit receipt and two SQL tests read it.

### 6. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # 8 tests, each prints PASS
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 48 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. The scoreboard compares three arms on 32 tasks. Always using claude-sonnet-4-5 passes 32/32 for 0.0036 credits. The AI_CLASSIFY router passes 31/32 but costs 4.23x as much. Untick **Count the router's own cost** and the same arm drops to 0.35x: the router itself is the cost.
2. Click the lean router's row: 5 puzzles were routed as arithmetic (shown in orange) and claude-haiku-4-5 still solved them. Request #16 is the one miss in both router arms.
3. In **Try it live**, pick Sample 3, choose the lean router and click **Route it**. You see the label, the routed model and the frontier model side by side, with tokens and latency. Switch to the AI_CLASSIFY router and run it again.
4. **Show me the router code** shows one AI_COMPLETE call with a JSON-schema enum; the scoreboard code is one join to usage history.
5. Open **How it works** for the five-box diagram with real object names.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.CROSS_LAB_ROUTER CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
