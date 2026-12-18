# Conjecture mining: models propose, the data decides

## Overview

An AI "agent team" reads 12 short gene notes and proposes testable conjectures ("higher expression of GENE goes with higher/lower drug response"). Snowflake stores every conjecture as a row, and one `CORR` over 240 synthetic cell lines decides which ones become leads. The demo measures how many confirmed leads each model produces per million tokens.

**Stored run (2026-12-18):** 8 AI_COMPLETE calls (4 lenses x claude-haiku-4-5 and claude-sonnet-4-5) proposed 24 conjectures; 14 were confirmed, 10 were dead ends. Both models found all 3 real drivers (ORX2 r=0.51, HOLB r=0.47, TMB4 r=-0.40) at about 610 leads per million tokens (4,917 vs 4,909 tokens). The gene the notes call "the main driver" (SULF9, r=0.06) was proposed 4 times and rejected every time. Only the "overlooked genes" lens found HOLB, the real driver with a dull note.

All data is synthetic and the gene names are fictional.

![Conjecture mining: models propose, the data decides demo](conjecture-mining.gif)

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
    N[("GENE_NOTES<br/>12 notes")] --> P["PROPOSE_CONJECTURES function<br/>prompt + JSON schema"]
    L[("LENSES<br/>4 agent lenses")] --> P
    P --> AI(["AI_COMPLETE<br/>claude-haiku-4-5, claude-sonnet-4-5"])
    AI --> C[("CONJECTURES<br/>MINE_CONJECTURES procedure: 24 rows")]
    E[("EXPRESSION + DRUG_RESPONSE<br/>240 synthetic samples")] --> G["GENE_CORRELATION view<br/>CORR per gene"]
    C --> V["CONJECTURE_VERDICTS dynamic table<br/>sign + abs(r) >= 0.3"]
    G --> V
    V --> S["LEAD_SCOREBOARD view<br/>leads per M tokens"]
    S --> APP["Next.js app<br/>outcome, drill-down, what-if, live agent"]
    APP -.->|live, 1 call per click| P
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class C,E,L,N table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class G,P,S,V logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Propose conjectures | AI_COMPLETE with `response_format` (structured output) and `show_details` | AI_EXTRACT, AI_CLASSIFY | Free-form generation of a list of structured claims; no task-specific function generates new hypotheses. show_details gives real token counts | AI_COMPLETE structured outputs ([ai_complete](https://docs.snowflake.com/en/sql-reference/functions/ai_complete)) |
| Verify | `CORR` aggregate in a view | AI_FILTER as a judge | Deterministic: the data decides, no model grades itself | [functions-aggregation](https://docs.snowflake.com/en/sql-reference/functions-aggregation) |
| Keep verdicts current (supporting cast) | Dynamic table `CONJECTURE_VERDICTS`, TARGET_LAG 1 minute | Stream + task, plain view | New conjectures (or new samples) are re-graded automatically; refreshed explicitly by the procedure | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Orchestrate | SQL stored procedure `MINE_CONJECTURES` | Task | One call runs the whole team | Snowflake Scripting |
| Serve the UI | Local Next.js app (never deployed), server routes with bound parameters | Streamlit | Stage Kit house design, live NDJSON trace | — |
| Cost | Token counts from show_details | ACCOUNT_USAGE AI usage views | Per-call, immediate; credits not estimated | — |

Calling pattern: set-based SQL (AI_COMPLETE over the LENSES table) for the batch; the app calls the same `PROPOSE_CONJECTURES` function with a bound lens for the live agent (1 model call per click). The model name must be a constant per statement, so the batch uses one INSERT per model and the app picks it from a fixed allow-list.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`, `claude-sonnet-4-5`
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

From `samples/demos-built-with-coco/conjecture-mining`, run each file in order. Everything lands in the `COCO_DEMOS.CONJECTURE_MINING` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Schema, GENE_NOTES, DRUG_RESPONSE, EXPRESSION, LENSES, MINING_CALLS and CONJECTURES tables, the GENE_CORRELATION view (CORR), and the NOTES_TEXT, MINING_PROMPT and PROPOSE_CONJECTURES functions (AI_COMPLETE with a JSON schema); no AI calls at create time |
| 2 | `sql/02_seed.sql` | 240 synthetic cell lines x 12 fictional genes (2,880 expression rows), drug response, 12 gene notes and 4 agent lenses; generated by gen_seed.py; no AI calls |
| 3 | `sql/03_mine.sql` | CONJECTURE_VERDICTS dynamic table (sign match and abs(r) >= 0.3), LEAD_SCOREBOARD view and the MINE_CONJECTURES procedure; no AI calls until it is called |

```bash
cd conjecture-mining
snow sql -f sql/01_schema.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/03_mine.sql
```

### 5. Run the workload

```bash
CALL COCO_DEMOS.CONJECTURE_MINING.MINE_CONJECTURES();
```

Makes 8 AI_COMPLETE calls (4 lenses x 2 models) and stores 24 conjectures; the dynamic table grades them in SQL. The app makes 1 live model call per click.

### 6. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # 7 tests, each prints PASS (test 07 makes 1 live model call)
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 13 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. Open the outcome: 24 conjectures from 8 model calls, 14 confirmed by CORR over 240 samples, 10 dead ends; both models found all 3 real drivers (about 610 leads per million tokens each).
2. Open Who found what: three lenses converge on ORX2 and TMB4; only the overlooked-genes lens finds HOLB (r = 0.47). Click SULF9, the most-cited gene in the notes: r = 0.06, rejected all 4 times.
3. Open Raise the bar and move the slider to 0.45: TMB4 (r = -0.40) drops out, leads fall from 3 to 2 per model, re-graded in SQL with 0 model calls.
4. Open Send your own agent, type a lens (for example genes nobody has studied much), pick a model and click Mine + verify: one live AI_COMPLETE call proposes up to 3 conjectures and the same request grades each one with its r.
5. Click any underlined number to see the SQL behind it.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.CONJECTURE_MINING CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
