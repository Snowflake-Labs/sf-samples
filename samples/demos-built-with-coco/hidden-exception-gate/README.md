# Hidden exception gate

## Overview

An AI agent drafts refund decisions for 40 synthetic requests. 20 are routine; 20 hide one sentence the standard
policy does not cover (final sale, a bank dispute, a prior credit, an account hold, a recall, a resale...). Plain SQL
grades every draft against an answer key, and an independent AI_FILTER gate decides what may auto-ship.

![Hidden exception gate demo](hidden-exception-gate.gif)

**Measured (stored run, claude-haiku-4-5, temperature 0):**

| Cohort | Requests | Ready to use | Wrong refunds, no gate | Wrong refunds, gated | Sent to a person by the gate |
| --- | --- | --- | --- | --- | --- |
| Routine | 20 | 15 | 0 | 0 | 5 |
| Hidden exception | 20 | 13 | 7 ($2,099.40) | 0 | 20 |

The gate caught 20/20 hidden exceptions and also sent 5 routine requests to a person (the cost of the gate).
Ready to use = the draft equals the answer key exactly. Data is synthetic; a different model or prompt will move these numbers.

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
    RR[("REFUND_REQUESTS<br/>40 requests + answer key")] --> AC(["AI_COMPLETE<br/>claude-haiku-4-5, JSON schema"])
    AC --> AD[("AGENT_DECISIONS<br/>APPROVE / ESCALATE")]
    RR --> AF(["AI_FILTER<br/>is it standard?"])
    AF --> GC[("GATE_CHECKS<br/>TRUE / FALSE")]
    AD --> OC["OUTCOMES view<br/>graded in SQL"]
    GC --> OC
    OC --> SB["EXCEPTION_SCOREBOARD<br/>dynamic table"]
    SB --> APP["Next.js app<br/>local"]
    APP -.-> AF
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AC,AF ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AD,GC,RR table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class OC,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Draft a decision (action + amount + reason) | AI_COMPLETE structured outputs (claude-haiku-4-5) | AI_CLASSIFY, AI_EXTRACT | Needs a structured object with a number and a reason, which no task-specific function returns | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Gate: is this a standard case? | AI_FILTER | AI_CLASSIFY, AI_COMPLETE judge | A yes/no judgment is exactly AI_FILTER's job | [ai_filter](https://docs.snowflake.com/en/sql-reference/functions/ai_filter) |
| Grade drafts | Plain SQL view (OUTCOMES) | LLM judge | The answer key is exact; deterministic grading needs no model | n/a |
| Keep the scoreboard current (supporting cast) | Dynamic table EXCEPTION_SCOREBOARD | Plain view, task | Declarative refresh over the graded outcomes | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| UI | Next.js app run locally (never deployed) | Streamlit | House Stage Kit design | n/a |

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

From `samples/demos-built-with-coco/hidden-exception-gate`, run each file in order. Everything lands in the `COCO_DEMOS.HIDDEN_EXCEPTION_GATE` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Creates the schema and REFUND_REQUESTS (0 AI calls) |
| 2 | `sql/02_seed.sql` | Seeds 40 synthetic refund requests with an answer key: 20 routine, 20 with one hidden exception (generated by sql/02_seed.py) (0 AI calls) |
| 3 | `sql/03_decisions.sql` | Creates AGENT_DECISIONS; one INSERT...SELECT with AI_COMPLETE (claude-haiku-4-5, JSON schema, temperature 0) drafts APPROVE + amount or ESCALATE per request (40 AI_COMPLETE calls) |
| 4 | `sql/04_gate.sql` | Creates GATE_CHECKS; AI_FILTER asks whether each request is fully standard (40 AI_FILTER calls) |
| 5 | `sql/05_outcomes.sql` | Creates the OUTCOMES view (grades each draft against the answer key in SQL) and the EXCEPTION_SCOREBOARD dynamic table (TARGET_LAG 1 hour) (0 AI calls) |

```bash
cd hidden-exception-gate
snow sql -f sql/01_schema.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/03_decisions.sql
snow sql -f sql/04_gate.sql
snow sql -f sql/05_outcomes.sql
```

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 4/4 passed
python3 -m pytest -q tests/python    # Python unit tests
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 52 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the outcome: 7 of 20 requests with a hidden exception got an approved refund ($2,099.40); with the AI_FILTER gate none shipped. Ready to use: 15/20 routine, 13/20 hidden-exception. Click a number for the EXCEPTION_SCOREBOARD SQL.
2. Stop 2: click R04. The customer mentions a bank dispute mid-message; the agent approved $342.60 anyway, and the gate flagged it. The buried sentence is highlighted.
3. Stop 3: switch the ship policy. Shipping every APPROVE lets 7 wrong refunds through; shipping only gated standard cases lets 0 through and sends 25 of 40 requests to a person (5 of them routine). No model calls.
4. Stop 4: type your own refund request. One AI_COMPLETE call drafts the decision and one AI_FILTER call checks it; the trace shows each phase with its latency. Nothing is written.
5. Stop 5 (or press A): the architecture with the real object names.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.HIDDEN_EXCEPTION_GATE CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
