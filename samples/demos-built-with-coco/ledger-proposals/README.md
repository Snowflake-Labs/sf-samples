# Ledger proposals: the AI proposes, the owner posts

## Overview

An AI bookkeeper (AI_CLASSIFY) proposes a general-ledger account for each of 40 synthetic bank lines. Proposals never post by themselves: only the owner's approve/reject call (procedure REVIEW_PROPOSAL) writes to GL_ENTRY, every step lands in AUDIT_EVENT, and the TRIAL_BALANCE dynamic table totals posted entries only.

![Ledger proposals: the AI proposes, the owner posts demo](ledger-proposals.gif)

**Measured:** 40/40 proposals matched the expected account; 0 rows in V_UNAPPROVED_POSTINGS; try-it AI_CLASSIFY call ~1.4 s.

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
    BL[("BANK_LINE<br/>40 lines")] --> CL(["AI_CLASSIFY<br/>one INSERT...SELECT"])
    CL --> PR[("GL_PROPOSAL<br/>status PROPOSED")]
    PR --> RV["REVIEW_PROPOSAL<br/>owner approves or rejects"]
    RV --> GL[("GL_ENTRY<br/>posted entries")]
    GL --> TB["TRIAL_BALANCE<br/>dynamic table"]
    RV --> AE[("AUDIT_EVENT<br/>every event")]
    CL --> AE
    TB --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class CL ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AE,BL,GL,PR table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class RV,TB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Propose an account | AI_CLASSIFY with label descriptions | AI_COMPLETE prompt, CLASSIFY_TEXT | Output is one label from a fixed list; task-specific function; batch over rows | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Approval write path | Snowflake Scripting procedure | App-side SQL, stream + task | One governed path, validates state and override account | [stored-procedures-snowflake-scripting](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-snowflake-scripting) |
| Supporting cast: totals | Dynamic table TRIAL_BALANCE (TARGET_LAG 1 minute) | Plain view, task | Declarative, stays current from posted entries only | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Invariant check | View V_UNAPPROVED_POSTINGS + SQL test | DMF | Simple assertion the tests and UI read; a DMF schedule is overkill for 40 rows | - |
| UI | Local Next.js app (not deployed) | Streamlit | Required by the build rules | - |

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

From `samples/demos-built-with-coco/ledger-proposals`, run each file in order. Everything lands in the `COCO_DEMOS.LEDGER_PROPOSALS` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_seed.sql` | Schema, chart of accounts and 40 synthetic bank lines |
| 2 | `sql/02_proposals_ledger.sql` | One INSERT...SELECT where AI_CLASSIFY proposes an account per line (nothing posts), the review procedure, the unapproved-postings check and the TRIAL_BALANCE dynamic table |

```bash
cd ledger-proposals
snow sql --enable-templating NONE -f sql/01_schema_and_seed.sql
snow sql --enable-templating NONE -f sql/02_proposals_ledger.sql
```

`--enable-templating NONE` is needed because a memo in the seed data contains `&`.

### 5. Verify with the tests

```bash
python3 tests/python/run_sql.py tests/sql/*.sql    # 5/5 PASS
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 8 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. The stats strip shows 40 AI proposals, 8 posted, 0 posted without approval, and 40/40 matching the expected account.
2. In the review queue, click #12 (CHIPOTLE TEAM LUNCH) to see the memo, the proposed account and the audit trail. Click **Approve & post**: the row turns APPROVED, TRIAL_BALANCE updates, and **Show me the code** shows the `CALL REVIEW_PROPOSAL(...)`.
3. Click #17, override the account, and approve it: the audit trail records OVERRIDDEN, then APPROVED.
4. In **Try it**, paste a memo, set the amount and click **Propose**. One live AI_CLASSIFY call returns a proposal that is PROPOSED, not posted; the code panel shows the exact SQL.
5. Open **How it works** for the six-box diagram and the three SQL statements. **Reset demo** restores the 40 proposed rows.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.LEDGER_PROPOSALS CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
