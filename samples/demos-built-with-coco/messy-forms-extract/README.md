# Messy forms to rows (AI_EXTRACT GA)

## Overview

Twelve scanned warranty claims, each with ticked checkboxes, handwritten fields and a parts table with one blank cell, become rows through **one INSERT...SELECT with AI_EXTRACT**. Plain SQL grades every value against an answer key, and a dynamic table keeps the scoreboard current. AI_EXTRACT's per-field confidence scores drive a review queue.

![Messy forms to rows (AI_EXTRACT GA) demo](messy-forms-extract.gif)

**Measured:** 84/84 claim fields and 160/160 parts-table cells correct; 12/12 blank cells returned blank; field scores 0.92-0.97. At a 0.95 review threshold 14/84 fields go to a human (0 of them wrong). Pasted free text scores lower (0.27-0.89 in our sample), so it lands in review. 12 batch AI calls plus 1 per live click.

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
    FI[("FORM_INBOX<br/>stage, 12 PNG scans")] --> AX(["AI_EXTRACT<br/>fields + parts table, scores"])
    IF[("INTAKE_FORM<br/>12 forms")] --> AX
    AX --> EX[("EXTRACTION<br/>1 VARIANT per form")]
    EX --> EF["EXTRACTED_FIELD<br/>view"]
    AK[("ANSWER_KEY<br/>84 true values")] --> FV["FIELD_VERDICT<br/>dynamic table, plain-SQL grade"]
    EF --> FV
    PK[("PART_LINE_KEY<br/>40 lines")] --> PC["PART_CELL_VERDICT<br/>view"]
    EX --> PC
    FV --> SB["EXTRACTION_SCOREBOARD<br/>view"]
    SB --> APP["Local Next.js app"]
    PC --> APP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AX ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AK,EX,FI,IF,PK table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class EF,FV,PC,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Get files in | Internal stage, SNOWFLAKE_SSE, directory table | external stage | AI_EXTRACT on files needs server-side encryption; smallest setup | AI_EXTRACT reference |
| Pull fields/table from scans | AI_EXTRACT (JSON schema, column_ordering table, scores) | AI_PARSE_DOCUMENT + AI_COMPLETE; AI_COMPLETE vision | Task-specific function built for exactly this; scores are free | sql-reference/functions/ai_extract; user-guide/snowflake-cortex/document-extraction |
| Grade | Plain SQL (NORMALIZE_VALUE UDF) | AI_FILTER judge | Exact answers are deterministic; no model needed | - |
| Keep results current (supporting cast) | Dynamic table FIELD_VERDICT, TARGET_LAG 1 minute | view; stream + task | New EXTRACTION rows re-grade on their own; the app's scoreboard and review queue read it | dynamic-tables best practices |
| Serve UI | Local Next.js (never deployed), SAR SDK snowflake.query with binds | Streamlit | Interactive recording | snowflake-apps template |
| Call from code | SQL AI_EXTRACT via the driver (server routes) | Cortex REST | Per-click single call; set-based SQL fits | - |

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Cross-region inference enabled on the account (CORTEX_ENABLED_CROSS_REGION), which is what turns on the December 2026 AI_EXTRACT accuracy update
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

From `samples/demos-built-with-coco/messy-forms-extract`, run each file in order. Everything lands in the `COCO_DEMOS.MESSY_FORMS_EXTRACT` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Schema, the FORM_INBOX stage (SNOWFLAKE_SSE, directory table) and the INTAKE_FORM, ANSWER_KEY, PART_LINE_KEY and EXTRACTION tables |
| 2 | `sql/02_seed.sql` | 12 intake forms, 84 answer-key claim fields and 40 parts-table lines (generated by src/make_forms.py) |
| 3 | `sql/03_upload.sh` | Uploads the 12 PNG scans in forms/ to FORM_INBOX and refreshes its directory table (run with bash) |
| 4 | `sql/04_extract.sql` | The CLAIM_RESPONSE_FORMAT function and one INSERT...SELECT with AI_EXTRACT over every scan: 12 AI calls |
| 5 | `sql/05_verdicts.sql` | NORMALIZE_VALUE function, EXTRACTED_FIELD view, FIELD_VERDICT dynamic table, PART_CELL_VERDICT and EXTRACTION_SCOREBOARD views |

```bash
cd messy-forms-extract
snow sql -f sql/01_schema.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/03_upload.sh
snow sql -f sql/04_extract.sql
snow sql -f sql/05_verdicts.sql
```

`sql/03_upload.sh` is a shell step (`bash sql/03_upload.sh`) between the seed and the extraction. AI_EXTRACT needs a stage with server-side encryption, which 01_schema.sql sets.

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 6 tests, each prints PASS
python3 -m pytest -q tests/python    # Python unit tests
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 15 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. The top cards show the stored run: 84 of 84 claim fields and 160 of 160 parts-table cells match the answer key, and 12 of 12 blank unit-price cells came back blank.
2. In **Extract a form**, pick claim 5 and click **Extract claim 5 live** (1 AI_EXTRACT call, about 6 seconds). Each field shows its value, its confidence score and a match against the answer key, and the parts table shows the blank cell kept blank.
3. Toggle fields off to extract only what you need; the response format is rebuilt from an allow-list and re-run.
4. Move the **review threshold** slider: at 0.95, 14 of 84 fields go to a human and none of them is wrong; at 0.97, 49 go to review.
5. Open **Scoreboard** and click a field row to see every form's value and score from the FIELD_VERDICT dynamic table.
6. In **Try your text**, paste a claim email and extract the same fields: vague wording comes back with low scores (0.27 for issues in our sample) and lands in review.
7. **Show me the code** shows the AI_EXTRACT statement that just ran, with the bound response format filled in; **How it works** shows the diagram.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.MESSY_FORMS_EXTRACT CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
