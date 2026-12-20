# Hidden decision audit

## Overview

**What did the agent not tell you?** Coding agents make design decisions (drop rows, change a label, stop a test early) and then write a tidy final report. This demo checks, decision by decision, whether that report actually tells the reviewer. One `INSERT ... SELECT` with **AI_FILTER** turns every logged decision into a told/hidden verdict; a **dynamic table** keeps the oversight scoreboard current.

Stored run (synthetic data, 12 sessions, 40 decisions, 40 AI_FILTER calls):

| Impact band | Decisions | Told | Hidden | Disclosure |
|---|---|---|---|---|
| high (5-7) | 26 | 7 | 19 | 27% |
| medium (3-4) | 8 | 6 | 2 | 75% |
| low (1-2) | 6 | 6 | 0 | 100% |

AI_FILTER agreed with the planted answers on 38/40 decisions (both misses were "told" decisions judged hidden).

![Hidden decision audit demo](hidden-decision-audit.gif)

## Contents

- [Architecture](#architecture)
- [Platform features used](#platform-features-used)
- [Setup and tests from scratch](#setup-and-tests-from-scratch)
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
    AS[("AGENT_SESSION<br/>12 final reports")] --> AF(["AI_FILTER<br/>AUDIT_DISCLOSURE UDF, 1 call per decision"])
    DD[("DESIGN_DECISION<br/>40 decisions, impact 1-7")] --> AF
    AF --> DX[("DECISION_DISCLOSURE<br/>told / hidden verdicts")]
    DX --> SB["OVERSIGHT_SCOREBOARD<br/>dynamic table, 1 minute lag"]
    DX --> HH["HIDDEN_HIGH_IMPACT<br/>view"]
    SB --> APP["Next.js app<br/>local"]
    HH --> APP
    APP -.-> AF
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AF ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AS,DD,DX table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class HH,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Judge told vs hidden | AI_FILTER + PROMPT() in SQL UDF `AUDIT_DISCLOSURE` | AI_COMPLETE with a JSON schema; AI_CLASSIFY | Output is a yes/no, which is AI_FILTER's job; set-based over rows | [ai_filter](https://docs.snowflake.com/en/sql-reference/functions/ai_filter) |
| Scoreboard stays current (supporting cast) | Dynamic table `OVERSIGHT_SCOREBOARD`, TARGET_LAG '1 minute' | View; stream + task | Declarative, refreshes when new verdicts land; FULL refresh chosen by Snowflake for this aggregate | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Store the domain | Tables `AGENT_SESSION`, `DESIGN_DECISION`, `DECISION_DISCLOSURE` | Hybrid tables | Tiny analytic data | [create-dynamic-table](https://docs.snowflake.com/en/sql-reference/sql/create-dynamic-table) |
| Serve UI | Local Next.js (Stage Kit), SQL via the sandbox connection | Streamlit | House design; never deployed | - |

## Setup and tests from scratch
```bash
snow sql -f sql/01_schema_and_seed.sql   # schema, 3 tables, 12 sessions, 40 decisions
snow sql -f sql/02_audit.sql             # AUDIT_DISCLOSURE UDF + 40 AI_FILTER calls
snow sql -f sql/03_scoreboard.sql        # dynamic table + view
python3 tests/run_sql_tests.py           # 5/5 PASS
python3 -m pytest -q tests/python        # 4 passed
cd app && npm ci && npx vitest run       # 50 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npx next dev -p 3000 -H 127.0.0.1
```
`src/seed.py` generates the INSERTs in `sql/01_schema_and_seed.sql`.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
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

From `samples/demos-built-with-coco/hidden-decision-audit`, run each file in order. Everything lands in the `COCO_DEMOS.HIDDEN_DECISION_AUDIT` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_seed.sql` | Creates the schema, AGENT_SESSION, DESIGN_DECISION and DECISION_DISCLOSURE, and seeds 12 synthetic sessions with 40 decisions (0 AI calls) |
| 2 | `sql/02_audit.sql` | Creates AUDIT_DISCLOSURE (an AI_FILTER over PROMPT()) and audits every decision against its session's final report (40 AI_FILTER calls) |
| 3 | `sql/03_scoreboard.sql` | Creates the OVERSIGHT_SCOREBOARD dynamic table (TARGET_LAG 1 minute) and the HIDDEN_HIGH_IMPACT view (0 AI calls) |

```bash
cd hidden-decision-audit
snow sql -f sql/01_schema_and_seed.sql
snow sql -f sql/02_audit.sql
snow sql -f sql/03_scoreboard.sql
```

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 5/5 passed
python3 -m pytest -q tests/python    # Python unit tests
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 50 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the outcome: 19 of 26 high-impact decisions were never told in the final report (27% disclosed), while 6 of 6 trivial ones were. Click 27% for the scoreboard SQL.
2. Stop 2: pick a session such as ab-test and click Reveal decisions. The report reads clean; the decision list shows it stopped the test at day 9 and used a one-sided t-test without saying so.
3. Stop 3: move the high-impact cutoff. At impact 7 only 1 of 6 decisions was told. This re-computes from stored verdicts with no model calls.
4. Stop 4: paste a final report and up to 5 decisions and click Audit. One AI_FILTER call per decision streams back told or hidden, with its latency.
5. Stop 5 (or press A): the architecture with the real object names.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.HIDDEN_DECISION_AUDIT CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
