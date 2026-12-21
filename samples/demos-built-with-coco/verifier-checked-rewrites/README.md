# Verifier-checked rewrites: models propose, the data decides

## Overview

Two models each rewrite 12 slow analytics queries to run faster, and each says whether its rewrite returns the same rows. A verifier written in plain SQL then runs both queries and decides. **3 of the 22 "same results" claims were wrong** (2 of 12 for claude-haiku-4-5, 1 of 10 for openai-gpt-5.4-nano), and the verifier caught all 3. It also found that 2 rewrites the nano model was unsure about were in fact SAME.

Tech story in one sentence: **one INSERT...SELECT with AI_COMPLETE structured outputs proposes 24 rewrites; one procedure compares row count, HASH_AGG(*) and a symmetric EXCEPT for each; a dynamic table keeps the per-model scoreboard.**

Stored run (2026-12-21, synthetic data: 400 orders, 60 customers, NULLs, ties and duplicates planted):

| Proposal | Trap | Model claimed | Verifier found |
| --- | --- | --- | --- |
| Q01-H | NULL inside NOT IN | same | DIFFERS: rewrite (`LEFT ANTI JOIN`) failed to compile |
| Q01-N | NULL inside NOT IN | same | DIFFERS: 0 rows -> 10 rows |
| Q12-H | NULL region in a correlated equality | same | DIFFERS: same 5 rows count, 2 rows differ |
| 21 others | | | SAME |

![Verifier-checked rewrites: models propose, the data decides demo](verifier-checked-rewrites.gif)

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
    OQ[("ORIGINAL_QUERIES<br/>12 slow queries")] --> AC(["AI_COMPLETE<br/>2 models, JSON schema"])
    AC --> RP[("REWRITE_PROPOSALS<br/>24 rewrites + claims")]
    OD[("ORDERS + CUSTOMERS<br/>400 + 60 rows")] --> CP["CHECK_PAIR procedure<br/>HASH_AGG + EXCEPT"]
    RP --> CP
    CP --> VD[("VERDICTS<br/>SAME / DIFFERS")]
    VD --> SB["REVIEW_SCOREBOARD<br/>dynamic table"]
    RP --> SB
    SB --> APP["Next.js app<br/>local"]
    APP -.-> CP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AC ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class OD,OQ,RP,VD table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class CP,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Call a model | AI_COMPLETE with `response_format` JSON schema (claude-haiku-4-5, openai-gpt-5.4-nano), temperature 0 | AI_CLASSIFY / AI_EXTRACT | The output is new SQL text plus a claim and reason: free-form generation, which no task-specific function returns | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Grade (verify) | Snowflake Scripting procedure CHECK_PAIR: EXECUTE IMMEDIATE, COUNT(*), HASH_AGG(*), symmetric EXCEPT | An LLM judge (AI_FILTER) | Equivalence on data is deterministic; a model must not grade a model | [hash_agg](https://docs.snowflake.com/en/sql-reference/functions/hash_agg) , [operators-query](https://docs.snowflake.com/en/sql-reference/operators-query) |
| Govern what runs | IS_READ_ONLY_SELECT SQL UDF guard (single SELECT/WITH, no DML/DDL, no 3-part names), owner's-rights procedure | none in-product for "run model SQL read-only" | Model-written SQL is executed; it must be read-only and stay in the demo schema | [stored-procedures-rights](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-rights) |
| Keep results current (supporting cast) | Dynamic table REVIEW_SCOREBOARD, TARGET_LAG 1 minute | view; stream + task | New verdicts update the per-model scoreboard with no orchestration code | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Serve the UI | Local Next.js app (never deployed), App SDK `snowflake.query` server-side | Streamlit | House design (Stage Kit) and live NDJSON trace | snowflake-apps skill |

Supporting cast: the dynamic table REVIEW_SCOREBOARD is what the app's headline reads; removing it removes the scoreboard.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`, `openai-gpt-5.4-nano`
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

From `samples/demos-built-with-coco/verifier-checked-rewrites`, run each file in order. Everything lands in the `COCO_DEMOS.VERIFIER_CHECKED_REWRITES` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_data.sql` | Creates the schema and seeds CUSTOMERS (60 rows) and ORDERS (400 rows) with NULLs, ties and duplicate keys (0 AI calls) |
| 2 | `sql/02_original_queries.sql` | Creates ORIGINAL_QUERIES with 12 slow queries, each with a named trap (0 AI calls) |
| 3 | `sql/03_verifier.sql` | Creates the IS_READ_ONLY_SELECT guard UDF and the CHECK_PAIR procedure (row count + HASH_AGG(*) + symmetric EXCEPT) (0 AI calls) |
| 4 | `sql/04_proposals.sql` | One INSERT...SELECT: AI_COMPLETE with a JSON schema writes a faster rewrite, an equivalence claim and a reason for each query and model into REWRITE_PROPOSALS (24 AI_COMPLETE calls) |
| 5 | `sql/05_verdicts_and_scoreboard.sql` | Creates VERDICTS and VERIFY_PENDING, verifies all 24 proposals, and creates the REVIEW_SCOREBOARD dynamic table (TARGET_LAG 1 minute) (0 AI calls) |

```bash
cd verifier-checked-rewrites
snow sql -f sql/01_schema_and_data.sql
snow sql -f sql/02_original_queries.sql
snow sql -f sql/03_verifier.sql
snow sql -f sql/04_proposals.sql
snow sql -f sql/05_verdicts_and_scoreboard.sql
```

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 5/5 passed
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 51 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the outcome: 3 of the 22 rewrites the models called equivalent were wrong (claude-haiku-4-5: 2 of 12, openai-gpt-5.4-nano: 1 of 10). Click a number for the REVIEW_SCOREBOARD SQL.
2. Stop 2: click Q12-H (revenue by region). The model said same; the verifier found the same row count but 2 rows that differ, because of a NULL region. Q01-N (NOT IN with a NULL) goes from 0 rows to 10.
3. Stop 3: switch the ship policy. Trusting the model's claim ships 3 wrong rewrites and holds back 2 correct ones; shipping only on CHECK_PAIR SAME ships 0 wrong. No model calls.
4. Stop 4: pick a query and one or both models and run it. Each model makes one live AI_COMPLETE call, then CHECK_PAIR verifies the rewrite; the trace shows each phase with its latency. Nothing is written.
5. Stop 5 (or press A): the architecture with the real object names.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.VERIFIER_CHECKED_REWRITES CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
