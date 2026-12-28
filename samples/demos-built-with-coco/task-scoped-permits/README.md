# Task-scoped permits: give the agent the task, not the table

## Overview

One customer-service agent handles 24 synthetic support tasks at a fictional outdoor retailer, twice:

- **ROLE_GRANT**: the agent reads whatever its role can see, the whole 12-column customer record, for every task.
- **PERMIT**: AI_CLASSIFY names each task's purpose; a permit grants that purpose only some data categories; object tags on the columns say which category each column is. The agent's read path keeps only the permitted keys, refuses purposes no permit covers (and loyalty offers to customers who did not opt in), and writes one execution-log row per read or refusal.

**Stored result (24 tasks):** personal fields read (contact, identity, payment) went from **144 to 26** (82% fewer); all fields from 288 to 89; **6 tasks refused** (4 out-of-scope, such as "export every customer email", and 2 offers to opted-out customers); 48 log rows. AI_CLASSIFY matched our expected purpose on 23 of 24 tasks (T05, "did my return get received", was labeled REFUND_REVIEW instead of ORDER_STATUS).

**Tech story in one sentence:** AI_CLASSIFY labels the purpose, a tag says what each column is, and one `OBJECT_PICK(OBJECT_CONSTRUCT(*), <permitted columns>)` in a procedure is the agent's only read path, with a log row for every call.

![Task-scoped permits: give the agent the task, not the table demo](task-scoped-permits.gif)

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
    AT[("AGENT_TASK<br/>24 support requests")] --> AC(["AI_CLASSIFY<br/>names the purpose"])
    AC --> PP[("PURPOSE_PERMIT<br/>purpose to categories")]
    CU[("CUSTOMER<br/>30 rows, 12 columns")] --> TG{{"DATA_CATEGORY<br/>object tag per column"}}
    TG --> CC["COLUMN_CATEGORY view<br/>TAG_REFERENCES_ALL_COLUMNS"]
    PP --> RT["RUN_TASK procedure<br/>OBJECT_PICK permitted keys"]
    CC --> RT
    RT --> EL[("EXECUTION_LOG<br/>1 row per read")]
    EL --> SB["PERMIT_SCOREBOARD view<br/>fields read per mode"]
    RT -.-> CP(["AI_COMPLETE<br/>reply from permitted fields"])
    SB --> APP["Next.js app<br/>local"]
    CP --> APP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AC,CP ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AT,CU,EL,PP table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class CC,RT,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  class TG gov
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · amber hexagon = policy or data metric function · purple box = local app

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Label the task's purpose | AI_CLASSIFY with label descriptions and task_description | AI_COMPLETE prompt | Output is one label from a fixed list: the task-specific function | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Say what each column holds (supporting cast) | Object tag DATA_CATEGORY + TAG_REFERENCES_ALL_COLUMNS | A hand-kept column list | Re-tag a column and every permit follows on the next call; removing the tags removes the demo | [tag_references_all_columns](https://docs.snowflake.com/en/sql-reference/functions/tag_references_all_columns) |
| Enforce the permit | SQL procedure with OBJECT_CONSTRUCT(*) + OBJECT_PICK | Dynamic SQL; masking policies | Masking and row access policies key on the role, and this demo's point is that one role runs every task; OBJECT_PICK needs no dynamic SQL | [object_pick](https://docs.snowflake.com/en/sql-reference/functions/object_pick) |
| Audit | Append-only EXECUTION_LOG table + PERMIT_SCOREBOARD view | Query history | One row per read with purpose, decision and exact fields returned | (plain SQL) |
| Reply from permitted data (live only) | AI_COMPLETE, claude-haiku-4-5, temperature 0, max_tokens 120 | AI_CLASSIFY/AI_EXTRACT | Free-form reply text; no task-specific function returns it | [ai_complete](https://docs.snowflake.com/en/sql-reference/functions/ai_complete) |

Honest limits: this is a demo of the permit *logic*. RUN_TASK runs with caller's rights (owner's-rights procedures cannot call `TAG_REFERENCES_ALL_COLUMNS`), so a real deployment would give the agent a role whose only grant is USAGE on the read path, which did not create (no new roles allowed).

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5 (AI_COMPLETE, live reply only)`
- CREATE TAG in the demo schema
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

From `samples/demos-built-with-coco/task-scoped-permits`, run each file in order. Everything lands in the `COCO_DEMOS.TASK_SCOPED_PERMITS` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_seed.sql` | Creates the schema, the DATA_CATEGORY tag on all 12 customer columns, 30 synthetic customers, 5 purposes, 6 permits and 24 agent tasks (0 model calls) |
| 2 | `sql/02_permit_logic.sql` | Creates the COLUMN_CATEGORY view over the tags, the RUN_TASK procedure (the agent's only read path) and the PERMIT_SCOREBOARD view (0 model calls) |
| 3 | `sql/03_classify_and_run.sql` | Labels each task's purpose with AI_CLASSIFY (24 calls), then runs every task in ROLE_GRANT and PERMIT mode (48 RUN_TASK calls, 48 EXECUTION_LOG rows) |

```bash
cd task-scoped-permits
snow sql -f sql/01_schema_and_seed.sql
snow sql -f sql/02_permit_logic.sql
snow sql -f sql/03_classify_and_run.sql
```

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 4 PASS
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npx vitest run    # 48 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the stored run: personal fields read fell from 144 (role grant) to 26 (permit), and 6 of 24 tasks were refused; click any number for the PERMIT_SCOREBOARD SQL.
2. Open a task: click T11, a refund, and drag the slider to compare the full record with the 5 fields the permit returned; click T21, a bulk email export, to see it refused with nothing read.
3. Change a permit: grant IDENTITY to REFUND_REVIEW and personal fields rise from 26 to 32; untick the opt-in rule and the 2 offers to opted-out customers go through.
4. Give the agent a task: type a request or pick a sample, choose a customer, and run it; the trace shows AI_CLASSIFY, two RUN_TASK reads and an AI_COMPLETE reply written only from the permitted fields. A refused request gets no model reply.
5. Reset live tasks removes only the rows the app added; How it works shows every object.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.TASK_SCOPED_PERMITS CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
