# One revenue definition, every team: composable semantic views

## Overview

Snowflake's composable semantic views (public preview, Dec 11 2026) add an `IMPORTS` clause to `CREATE SEMANTIC VIEW`.
This demo defines **net revenue once** in a shared semantic view, has a finance view and a sales view **import** it,
and compares them with a copy-pasted sales view that carries its own (stale) revenue rule.

Measured in this build (300 synthetic orders, 40 customers):

| Question: net revenue, all of 2026 | SV_CORE_REVENUE | SV_FINANCE (IMPORTS) | SV_SALES (selective IMPORTS) | SV_SALES_COPIED |
| --- | --- | --- | --- | --- |
| Seed rule (refunds count) | $1,369,170 | $1,369,170 | $1,369,170 | $1,515,450 (+$146,280, +10.7%) |
| After one rule change (refunds excluded) | $1,218,450 | $1,218,450 | $1,218,450 | $1,515,450 (+$297,000) |

Cortex Analyst (REST API) answers "What is net revenue by region?" over SV_FINANCE with AMER $495,226 and over
SV_SALES_COPIED with AMER $532,354: same question, same model (claude-sonnet-4-6, chosen by Analyst), different number.
It also inherited the core view's `AI_SQL_GENERATION` instruction (round to whole dollars) through the import.

![One revenue definition, every team: composable semantic views demo](composable-semantic-layer.gif)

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
    SO{{"SALES_ORDER<br/>300 orders, NULL_COUNT + DUPLICATE_COUNT data metric function"}} --> RO["RECOGNIZED_ORDER view<br/>orders x revenue rule"]
    RR[("REVENUE_RULE<br/>which statuses count")] --> RO
    RO --> CORE["SV_CORE_REVENUE<br/>net_revenue defined once"]
    CORE -->|IMPORTS| FIN["SV_FINANCE<br/>+ ORDER_COST, gross_margin"]
    CORE -->|selective IMPORTS| SAL["SV_SALES<br/>+ avg_deal_size"]
    SO -.->|copy-paste| COPY["SV_SALES_COPIED<br/>own revenue rule"]
    FIN --> CA(["Cortex Analyst REST API<br/>question to SQL"])
    COPY --> CA
    CA --> APP["Next.js app<br/>board, rule toggle, ask, DDL"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class CA ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class RR table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class COPY,CORE,FIN,RO,SAL logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  class SO gov
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · amber hexagon = policy or data metric function · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Store and model | Tables + a view applying the revenue rule | Dynamic table | Rule changes must be visible on the next query; a plain view has no lag | semantic views best practices (modeling) |
| Share business definitions | Composable semantic views (`IMPORTS`, selective `DIMENSIONS`/`METRICS`) | Copying definitions into each view; one monolithic view | Built for exactly this job; late binding means one change reaches every importer | [composable-semantic-views](https://docs.snowflake.com/en/user-guide/views-semantic/composable-semantic-views) |
| Query the layer | `SEMANTIC_VIEW()` clause | Raw SQL over base tables | Uses the metric definitions, not a re-implementation | [querying](https://docs.snowflake.com/en/user-guide/views-semantic/querying) |
| Call a model | Cortex Analyst REST API (`/api/v2/cortex/analyst/message`) | AI_COMPLETE writing SQL; Cortex Agent | Analyst is the feature built for questions over a semantic view; REST gives per-request control from the app server | [rest-api](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst/rest-api) |
| Govern AI metadata | `AI_SQL_GENERATION` on the core, inherited by default | Repeating instructions per view | Shows controlled AI metadata inheritance | composable semantic views page |
| Observe data quality (supporting cast) | Data metric functions NULL_COUNT, DUPLICATE_COUNT on SALES_ORDER | Hand-written checks | The shared layer is only as trustworthy as its base table; the app shows the counts | [data-quality-intro](https://docs.snowflake.com/en/user-guide/data-quality-intro) |
| Serve the UI | Local Next.js app (never deployed) | Streamlit | Required recording surface | snowflake-apps skill template |

Model calls: no AI function is used for deterministic work; drift is plain arithmetic. The only model calls are Cortex
Analyst requests (1 per compared view, max 2 per click).

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-sonnet-4-6 (selected by Cortex Analyst)`
- Composable semantic views are a preview feature (open to all accounts per the docs)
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

From `samples/demos-built-with-coco/composable-semantic-layer`, run each file in order. Everything lands in the `COCO_DEMOS.COMPOSABLE_SEMANTIC_LAYER` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_seed.sql` | CUSTOMER (40), SALES_ORDER (300), ORDER_COST (300) and REVENUE_RULE (3) tables plus the RECOGNIZED_ORDER view; no AI calls |
| 2 | `sql/02_semantic_views.sql` | SV_CORE_REVENUE (net revenue defined once), SV_FINANCE (IMPORTS all + ORDER_COST and gross_margin), SV_SALES (selective IMPORTS + avg_deal_size) and the copy-pasted SV_SALES_COPIED; no AI calls |
| 3 | `sql/03_quality_checks.sql` | NULL_COUNT and DUPLICATE_COUNT data metric functions on SALES_ORDER, TRIGGER_ON_CHANGES |

```bash
cd composable-semantic-layer
snow sql --enable-templating NONE -f sql/01_seed.sql
snow sql --enable-templating NONE -f sql/02_semantic_views.sql
snow sql --enable-templating NONE -f sql/03_quality_checks.sql
```

### 5. Run the workload

No batch AI workload. The app calls Cortex Analyst live: 1 call per compared view, at most 2 per click.

### 6. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # 7 tests, each prints PASS
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 10 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. Open Revenue board: four semantic views answer net revenue by region. SV_FINANCE and SV_SALES match SV_CORE_REVENUE at $1,369,170; SV_SALES_COPIED shows $1,515,450 (+$146,280, +10.7%).
2. In the Revenue rule panel click REFUNDED to exclude refunds: core, finance and sales all drop to $1,218,450 on the next query; the copy stays at $1,515,450 (+$297,000).
3. Turn on Show me the code to see the one UPDATE on REVENUE_RULE and the SEMANTIC_VIEW query each view ran.
4. Open Ask Cortex Analyst and ask 'What is net revenue by region?' over SV_FINANCE and SV_SALES_COPIED: AMER comes back as $495,226 vs $532,354.
5. Open Import graph and click SV_SALES: its DDL imports two dimensions and two metrics from SV_CORE_REVENUE and adds one local metric.
6. Click Reset demo rule to restore the seed values.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.COMPOSABLE_SEMANTIC_LAYER CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
