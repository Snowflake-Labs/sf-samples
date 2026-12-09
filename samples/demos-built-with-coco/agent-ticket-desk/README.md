# Agent ticket desk

## Overview

Four AI agents filed **27 reports** about **12 real issues**. The desk turns them into **13 tickets** (14 repeat jobs avoided, 0 wrong merges), and when all 4 agents claim from the same queue at the same moment, exactly one wins each ticket (**0 double claims**).

Tech story in one line: *AI_CLASSIFY picks the queue, AI_EMBED fingerprints the report, and plain SQL merges duplicates and hands out work one claim at a time.*

![Agent ticket desk demo](agent-ticket-desk.gif)

## Contents

- [Architecture](#architecture)
- [Platform features used](#platform-features-used)
- [Measured results](#measured-results)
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
    REP[("AGENT_REPORT<br/>27 reports")] --> TRI(["REPORT_TRIAGE<br/>AI_CLASSIFY: queue"])
    REP --> FP(["REPORT_FINGERPRINT<br/>AI_EMBED"])
    TRI --> MERGE["MERGE_AT<br/>VECTOR_COSINE_SIMILARITY, threshold"]
    FP --> MERGE
    MERGE --> TK[("TICKET / TICKET_MEMBER<br/>tables")]
    TK --> CLAIM["CLAIM_NEXT_TICKET<br/>procedure, one conditional UPDATE"]
    CLAIM --> BOARD["TICKET_BOARD<br/>dynamic table"]
    BOARD --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class FP,TRI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class REP,TK table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class BOARD,CLAIM,MERGE logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Triage | AI_CLASSIFY with label descriptions | AI_COMPLETE prompt | Output is a label; task-specific function | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Duplicate detection | AI_EMBED (snowflake-arctic-embed-l-v2.0) + VECTOR_COSINE_SIMILARITY | AI_SIMILARITY per pair (112 calls), Cortex Search | 27 model calls instead of 112; threshold what-if costs no model calls | [ai_similarity](https://docs.snowflake.com/en/sql-reference/functions/ai_similarity), ai_embed |
| Merge policy | SQL UDTF MERGE_AT / MERGE_QUALITY_AT | Python | Deterministic, a few lines of SQL | Snowflake SQL UDTF docs |
| Claim work | Snowflake Scripting procedure, conditional UPDATE | stream + task | One statement guarantees one winner per ticket | Snowflake Scripting docs |
| Keep board current (supporting cast) | Dynamic table TICKET_BOARD, TARGET_LAG 1 minute | view | Board refreshes after claims without a scheduler | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| UI | Local Next.js (snowflake-apps template), never deployed | - | Recording only | snowflake-apps skill |

## Measured results
- AI_CLASSIFY: 26/27 queues correct (report 1, a cents-vs-dollars invoice export bug, went to data_pipeline; its duplicates stayed in billing, so it is the 1 "duplicate missed").
- Similarity: same-issue pairs >= 0.68; different issues in the same queue <= 0.45.
- Threshold 0.60: 13 tickets, 14 repeat jobs avoided, 1 duplicate missed, 0 wrong merges. Threshold 0.80: 20 tickets, 8 missed.
- Race on queue `access`: all 4 agents picked T-7; 1 claimed it, 3 got "already claimed".
- AI calls in setup: 27 AI_CLASSIFY + 27 AI_EMBED = 54. Live "File it" = 2 calls per click.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `snowflake-arctic-embed-l-v2.0 (AI_EMBED)`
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

From `samples/demos-built-with-coco/agent-ticket-desk`, run each file in order. Everything lands in the `COCO_DEMOS.AGENT_TICKET_DESK` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Schema and tables for reports, triage, fingerprints, tickets and claims |
| 2 | `sql/02_seed.sql` | 27 synthetic agent reports across 12 real issues |
| 3 | `sql/03_triage_and_fingerprint.sql` | One AI_CLASSIFY per report (queue) and one AI_EMBED per report (fingerprint): 54 AI calls |
| 4 | `sql/04_merge_policy.sql` | Pairwise similarity view and the merge-threshold functions (plain vector math, no model calls) |
| 5 | `sql/05_tickets_and_claims.sql` | Materializes tickets and creates the CLAIM_NEXT_TICKET and RESET_CLAIMS procedures |
| 6 | `sql/06_board.sql` | The TICKET_BOARD dynamic table |

```bash
cd agent-ticket-desk
snow sql -f sql/01_schema.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/03_triage_and_fingerprint.sql
snow sql -f sql/04_merge_policy.sql
snow sql -f sql/05_tickets_and_claims.sql
snow sql -f sql/06_board.sql
```

### 5. Verify with the tests

```bash
snow sql -f tests/run_all.sql    # 10 rows, every one PASS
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

1. The KPIs show 27 reports from four agents turned into 13 tickets, with 14 repeat jobs avoided.
2. Click a ticket (for example T-4) to see the 3 reports from different agents merged into it, with their cosine scores. **Show me the code** shows the query.
3. Move the threshold slider to 0.80: tickets jump to 20 and 8 duplicates are missed. Move it back to 0.60. No model calls are made.
4. File a new report, for example "The orders table is empty this morning...". It lands in the data_pipeline queue as a duplicate of T-4 (cosine 0.87), and you can see the AI_CLASSIFY and AI_EMBED SQL.
5. Pick the `access` queue and click **Claim at once**: one agent wins and the other three are told the ticket is already claimed, so double claims stay at 0. **Reset claims** puts the board back.
6. Open **How it works** for the diagram.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.AGENT_TICKET_DESK CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
