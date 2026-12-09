# Quantum-risk crypto inventory

## Overview

One `INSERT...SELECT` with `AI_CLASSIFY` labels 48 crypto config/code lines by algorithm family (48/48 correct), a dynamic table turns them into a post-quantum migration backlog, and a slider applies Mosca's inequality: with a 10-year quantum horizon, 16 of 30 RSA/ECC findings are already exposed to "harvest now, decrypt later" (26 at 5 years, 8 at 15 years). Synthetic data.

![Quantum-risk crypto inventory demo](quantum-crypto-inventory.gif)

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
    CF[("CRYPTO_FINDING<br/>48 findings")] --> CL(["AI_CLASSIFY<br/>one INSERT...SELECT"])
    CL --> AL[("ALGORITHM_LABEL<br/>table")]
    DMF{{"UNLABELED_FINDINGS<br/>data metric function"}} -.-> AL
    AL --> MB["MIGRATION_BACKLOG<br/>dynamic table, Mosca's rule"]
    MB --> EC["EXPOSED_COUNT years<br/>SQL UDF"]
    EC --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class CL ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AL,CF table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class EC,MB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  class DMF gov
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · amber hexagon = policy or data metric function · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Label algorithm family | AI_CLASSIFY with label descriptions + task_description | AI_COMPLETE, regex | Output is a label; task-specific function, batch in one INSERT...SELECT | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Exposure math | Plain SQL + SQL UDF | AI_COMPLETE | Deterministic; no model needed | - |
| Keep backlog current (supporting cast) | Dynamic table, TARGET_LAG 1 hour, INCREMENTAL | View, stream+task | New findings/labels flow into the backlog with no orchestration | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Data quality (supporting cast) | Custom DMF, TRIGGER_ON_CHANGES | Hand-written check query | Unlabeled or off-label rows are measured by the platform | [data-quality-custom-dmfs](https://docs.snowflake.com/en/user-guide/data-quality-custom-dmfs) |
| Serve UI | Local Next.js (snowflake-apps template), not deployed | Streamlit | Needed for the recorded demo | - |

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

From `samples/demos-built-with-coco/quantum-crypto-inventory`, run each file in order. Everything lands in the `COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_findings.sql` | Schema and 48 synthetic crypto config and code findings across 12 systems |
| 2 | `sql/02_algorithm_label.sql` | One INSERT...SELECT where AI_CLASSIFY labels every finding by algorithm family (48 calls) |
| 3 | `sql/03_backlog.sql` | The MIGRATION_BACKLOG dynamic table (Mosca's inequality) and the EXPOSED_COUNT(years) function |
| 4 | `sql/04_quality.sql` | The UNLABELED_FINDINGS data metric function, attached to the label table |

```bash
cd quantum-crypto-inventory
snow sql -f sql/01_findings.sql
snow sql -f sql/02_algorithm_label.sql
snow sql -f sql/03_backlog.sql
snow sql -f sql/04_quality.sql
```

`src/seed.py` generates the seed rows; `sql/01_findings.sql` already contains its output, so you only need it to change the data.

### 5. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # 7 tests pass
python3 -m pytest tests/python    # Python unit tests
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

1. The Backlog tab shows 48 findings, labeled 48/48 correctly by AI_CLASSIFY: 30 are quantum-vulnerable and 16 are exposed at a 10-year horizon.
2. Drag the horizon slider to 5 years (26 exposed), then 15 (8 exposed). **Show me the code** shows one bound-parameter SELECT on the dynamic table.
3. Click the legal-archive RSA row: a 30-year shelf life plus migration time means it is exposed at any horizon under 33 years.
4. In **Try it**, paste `ssl_ecdh_curve X25519MLKEM768:X25519` (labeled POST_QUANTUM, quantum-safe), then a `prime256v1` line (labeled ECC, vulnerable). The exact AI_CLASSIFY SQL is shown.
5. Open **How it works** for the six-box diagram.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
