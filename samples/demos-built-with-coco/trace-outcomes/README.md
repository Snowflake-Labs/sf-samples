# Trace Outcomes

## Overview

Agent traces don't need a separate store to be useful. 120 synthetic support-agent runs are stored as 483 OpenTelemetry-shaped spans (VARIANT attributes) in `TRACE_SPAN`, joined 1:1 to each ticket's outcome. A dynamic table scores 5 span patterns by reopen rate. Measured: refunds issued **without an order lookup reopened 6/13 (46%)** vs **10/107 (9.3%)** for every other run (CSAT 3.08 vs 4.35). One INSERT...SELECT with **AI_CLASSIFY** labeled all 120 final replies; 120/120 matched the action tool each run actually called. Traces and outcomes are **synthetic** (seeded so skipped lookups cause wrong-order refunds); the join, AI labels and refresh are real.

**Tech story in one sentence:** traces are rows, so "which agent step causes reopened tickets?" is one JOIN of `TRACE_SPAN` to `TICKET_OUTCOME`, kept current by a dynamic table.

![Trace Outcomes demo](trace-outcomes.gif)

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
- [Caveats](#caveats)

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart LR
  subgraph canvas[" "]
    direction LR
    TS[("TRACE_SPAN<br/>VARIANT attributes")] --> RS["RUN_SHAPE<br/>view: span patterns per run"]
    AR[("AGENT_RUN<br/>table")] --> RL(["REPLY_LABEL<br/>AI_CLASSIFY per final reply"])
    TO[("TICKET_OUTCOME<br/>reopened, CSAT, refund")] --> PO["PATTERN_OUTCOME<br/>dynamic table, 1 min lag"]
    RS --> PO
    RL --> PO
    EM["EMIT_RUNS / RESET_DEMO<br/>procedures"] -.-> AR
    PO --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class RL ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AR,TO,TS table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class EM,PO,RS logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Store traces | Tables + VARIANT `attributes` | AI Observability (TruLens) event table; Cortex AI Gateway OTLP traces | Both alternatives need an account event table or a gateway endpoint + PAT, outside's rules; plain tables keep traces joinable next to business data | [reference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/ai-observability/reference) ; .../cortex-ai-gateway/observability |
| Model trace patterns | View `RUN_SHAPE` (BOOLOR_AGG, COUNT_IF) | AI_CLASSIFY over raw spans | Deterministic, so plain SQL beats a model call | [boolor_agg](https://docs.snowflake.com/en/sql-reference/functions/boolor_agg) |
| Keep scoreboard current (**supporting cast**) | Dynamic table `PATTERN_OUTCOME`, TARGET_LAG 1 minute | Stream + task; plain view | Built for "keep this aggregate current"; Snowflake chose FULL refresh (complex query), fine at this size | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Model call | AI_CLASSIFY (4 labels) on each final reply, and live in the app | AI_COMPLETE with a prompt | Output is a label, so the task-specific function | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| New traffic / reset | SQL stored procedures | Task (scheduled) | On-demand from a button; no schedule needed | [stored-procedures-snowflake-scripting](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-snowflake-scripting) |
| Serve the UI | Local Next.js (Snowflake Node driver), never deployed | Streamlit | Interactive recording | n/a |

Supporting cast earns its place: the "Emit 10 new runs" button changes the scoreboard (46% -> 53% in the recording) only because the dynamic table refreshes.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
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

From `samples/demos-built-with-coco/trace-outcomes`, run each file in order. Everything lands in the `COCO_DEMOS.TRACE_OUTCOMES` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Schema and the run, span, outcome, label and span-pattern tables |
| 2 | `sql/02_generate.sql` | The GENERATE_RUNS procedure: deterministic synthetic agent traces |
| 3 | `sql/02b_seed.sql` | Generates 120 runs with their spans and ticket outcomes |
| 4 | `sql/03_views.sql` | The RUN_SHAPE view and the PATTERN_OUTCOME dynamic table (reopen rate with and without each span pattern) |
| 5 | `sql/04_label_and_actions.sql` | One INSERT...SELECT where AI_CLASSIFY labels every final reply (120 calls), plus the EMIT_RUNS and RESET_DEMO procedures |

```bash
cd trace-outcomes
snow sql -f sql/01_schema.sql
snow sql -f sql/02_generate.sql
snow sql -f sql/02b_seed.sql
snow sql -f sql/03_views.sql
snow sql -f sql/04_label_and_actions.sql
```

### 5. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # 5 files, all PASS
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # all tests pass
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. The Explore tab KPIs show 120 runs and 483 spans, and that 46% of one pattern's runs reopen against 9% overall.
2. Click the "Refund, no lookup" bar: 6 of 13 of those runs reopened, against 10 of 107 for everything else. **Show me the code** shows the query on `PATTERN_OUTCOME`.
3. Click a reopened run to see its span waterfall. It has plan, refund_api and reply, but no lookup_order.
4. In **Try it**, paste any agent reply. One AI_CLASSIFY call labels it, and you see the exact SQL.
5. Click **Emit 10 new runs**: the counts move to 130 and the dynamic table refreshes. **Reset** restores the 120 seed runs.
6. Open **How it works** for the six-box diagram and the key SQL.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.TRACE_OUTCOMES CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.

## Caveats
- Data is synthetic; outcomes were seeded to depend on skipped lookups and retries. The point is the mechanism, not the 46%.
- "Slow run" and "2+ retries" match the same 28 runs because retries are what make runs slow in this seed.
- AI_CLASSIFY 120/120 agreement is on clearly worded synthetic replies.
