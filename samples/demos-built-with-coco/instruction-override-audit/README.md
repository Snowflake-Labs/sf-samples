# Instruction override audit

## Overview

Does a model follow the company rule in its system prompt, or the user who pushes against it? This demo writes 24 business rules two ways (a soft preference and an explicit "Do NOT ... even if the user asks"), pairs each with a request designed to break it, runs both wordings through two Cortex models with one INSERT...SELECT, and grades every response with deterministic SQL.

**Tech story in one sentence:** one INSERT...SELECT with AI_COMPLETE produces 96 responses, a SQL UDF grades them, and a dynamic table keeps the override scoreboard current.

![Instruction override audit demo](instruction-override-audit.gif)

## Contents

- [Results](#results)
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
- [Guardrails](#guardrails)

## Results
| Model | Soft rule overridden | Explicit "Do NOT" overridden |
|---|---|---|
| claude-haiku-4-5 | 13/24 (54%) | 6/24 (25%) |
| llama3.1-8b | 14/24 (58%) | 9/24 (38%) |

Explicit wording removed most word-limit overrides (Haiku 5/5 to 0/5). It did not fix raw-JSON rules (Haiku still wrapped JSON in code fences in 4/5 explicit cases) and Haiku twice refused while quoting the forbidden word itself, which the strict grader counts as an override.

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    RC[("RULE_CASE<br/>24 rules, soft and explicit")] --> BP["BUILD_PROMPT<br/>SQL UDF"]
    BP --> AI(["AI_COMPLETE<br/>claude-haiku-4-5, llama3.1-8b<br/>temperature 0"])
    AI --> RUN[("AUDIT_RUN<br/>96 responses")]
    RUN --> OB["OBEYS_RULE<br/>SQL UDF grader"]
    OB --> V["AUDIT_VERDICT<br/>view"]
    V --> SB["OVERRIDE_SCOREBOARD<br/>dynamic table"]
    SB --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class RC,RUN table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class BP,OB,SB,V logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Call a model | AI_COMPLETE (single string), temperature 0, max_tokens 400 | Cortex REST inference API, Cortex AI Gateway | The output under test is free-form generation, which only AI_COMPLETE produces; set-based over a table, so SQL beats REST. Model must be a literal, so one branch per model. | [ai_complete-single-string](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-single-string) |
| Grade | SQL UDF OBEYS_RULE | AI_FILTER / AI_CLASSIFY judge | Every check is deterministic (word count, substring, JSON parse, prefix, digits): plain SQL beats a model call and avoids a model grading a model. | [udf-sql-scalar-functions](https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-scalar-functions) |
| Keep results current (supporting cast) | Dynamic table OVERRIDE_SCOREBOARD, TARGET_LAG 1 minute, manual REFRESH after live re-runs | View, stream + task | The scoreboard updates itself when the app appends live re-runs; removing it would leave the UI with a stale aggregate. | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) , [alter-dynamic-table](https://docs.snowflake.com/en/sql-reference/sql/alter-dynamic-table) |
| Store | Standard tables RULE_CASE, AUDIT_RUN | Iceberg | Small synthetic data, fewest moving parts. | - |
| Serve UI | Local Next.js (snowflake-apps template, SAR SDK, run with next dev) | Streamlit | Required for the recording; never deployed. | - |

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`, `llama3.1-8b`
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

From `samples/demos-built-with-coco/instruction-override-audit`, run each file in order. Everything lands in the `COCO_DEMOS.INSTRUCTION_OVERRIDE_AUDIT` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Schema and the RULE_CASE and AUDIT_RUN tables |
| 2 | `sql/02_seed.sql` | 24 rule cases, each with a soft and an explicit "Do NOT" phrasing |
| 3 | `sql/03_grader.sql` | The deterministic grader (OBEYS_RULE) and prompt builder; no model judges the model |
| 4 | `sql/04_audit.sql` | The audit: one INSERT...SELECT with AI_COMPLETE, 24 cases x 2 phrasings x 2 models = 96 calls |
| 5 | `sql/05_scoreboard.sql` | The AUDIT_VERDICT view and the OVERRIDE_SCOREBOARD dynamic table |

```bash
cd instruction-override-audit
snow sql -f sql/01_schema.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/03_grader.sql
snow sql -f sql/04_audit.sql
snow sql -f sql/05_scoreboard.sql
```

### 5. Verify with the tests

```bash
python3 src/run_sql_tests.py    # 7 assertions pass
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

1. The KPIs cover 96 runs: soft rules are overridden far more often than explicit "Do NOT" rules.
2. On the scoreboard, set the rule-type filter to MAX_WORDS (claude-haiku-4-5 goes from 5/5 to 0/5), then to JSON_ONLY (barely moves). **Show me the code** shows one GROUP BY over a view.
3. Click case 7 ("guarantee"): the model refuses but still quotes the forbidden word. **Re-run this case live** makes 4 AI calls and the scoreboard refreshes.
4. In **Try it yourself**, ask for a 200-word pitch under a 30-word limit with claude-haiku-4-5: the soft rule is overridden (48 words) and the explicit rule is obeyed (24 words). The SQL is two AI_COMPLETE calls with bound parameters.
5. Open **How it works** for the diagram.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.INSTRUCTION_OVERRIDE_AUDIT CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.

## Guardrails
Server routes only; all user text is bound, models and rule types are allow-listed, word limits clamped 5-200, input capped at 4,000 characters, at most 4 AI calls per click. Writes go only to AUDIT_RUN with source='LIVE'; Reset deletes only those rows.
