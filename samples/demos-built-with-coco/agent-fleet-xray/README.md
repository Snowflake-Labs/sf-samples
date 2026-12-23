# Agent Fleet X-Ray: from horrendogram to answer

## Overview

A fleet of 200 AI agent ensembles talks to itself constantly. Drawn as a graph, its message log is
a horrendogram: thousands of lines, impossible to read, and the risky sessions are in there
somewhere. People reviewing transcripts catch a few of them. One query over the log catches all of
them.

This demo builds a synthetic fleet in Snowflake, shows it as the hairball, then untangles it:

| | Spot check (people read 10% of transcripts) | One SQL query over the message log |
|---|---|---|
| Sessions read | 153 of 1,560 | all 1,560 |
| Unsupervised reads of restricted data found | **2 of 24** | **24 of 24** |
| Model calls | 0 | 0 |

A "risky session" here is one that read a RESTRICTED table with no researcher in the loop (nobody
sent it, or received from it, a single message in that session). All numbers above come from the
demo's own tables; the spot-check sample is seeded with `HASH`, so every run gives the same result.

0 of 861 simulated rogue deployments, and by its chart of 1,007 agent ensembles. Everything here is
synthetic; no real agent, researcher or organisation is modelled.

![Agent Fleet X-Ray: from horrendogram to answer demo](agent-fleet-xray.gif)

## Contents

- [What it shows](#what-it-shows)
- [Platform features used](#platform-features-used)
- [Architecture](#architecture)
- [Run it](#run-it)
- [Recreate this demo](#recreate-this-demo)
  - [1. Prerequisites](#1-prerequisites)
  - [2. Get the code](#2-get-the-code)
  - [3. Create the shared database and warehouse (once for all demos)](#3-create-the-shared-database-and-warehouse-once-for-all-demos)
  - [4. Create the demo objects](#4-create-the-demo-objects)
  - [5. Verify with the tests](#5-verify-with-the-tests)
  - [6. Run the demo app (local only)](#6-run-the-demo-app-local-only)
  - [7. Try the app](#7-try-the-app)
  - [8. Clean up](#8-clean-up)

## What it shows

1. **Every miss, found.** The outcome: 24 of 24 risky sessions by one query, against 2 by a 10%
   transcript spot check. Every number opens its exact SQL.
2. **From horrendogram to lanes.** The fleet's busiest 900 message links (grey) and researcher
   messages (green) as a hairball. **Untangle** regroups the same 200 ensembles into the 4 lanes
   AI_CLASSIFY gave their jobs and draws each risky read as an arrow into the table it touched.
3. **What nobody reviewed.** The 26 reads in 24 sessions, by table, each with its session's SQL.
4. **Label a new ensemble.** Describe a new ensemble; AI_CLASSIFY puts it in a lane live (one
   call, streamed).
5. **How it works.** The architecture.

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Find every unsupervised restricted read, and keep it current | Dynamic table `UNREVIEWED_RESTRICTED_READ` | A view; a stream plus a task | Results are stored and refresh on their own as sessions land (TARGET_LAG 1 hour), with no scheduler to run | Dynamic tables |
| Per-ensemble oversight summary | Dynamic table `ENSEMBLE_OVERSIGHT` | A view | Stays in step with the findings table it reads | Dynamic tables |
| Group 200 ensembles into readable lanes | `AI_CLASSIFY` (one call per distinct job) | AI_COMPLETE with a prompt | A label from a fixed list is exactly AI_CLASSIFY's job | AI_CLASSIFY |
| Label a new ensemble live | `AI_CLASSIFY` with a bound parameter | — | Same lanes the map uses | AI_CLASSIFY |
| Grade and compare | Plain SQL | A model judge | Counting is deterministic | — |

**A finding about AI_CLASSIFY:** classifying all 200 ensembles one row at a time gave identical
descriptions different labels (12 "Internal use scan" ensembles split 3/9 between two lanes), so the
map jittered. Classifying each of the 16 distinct jobs once and joining the label back fixed it,
and cut the model calls from 200 to 16. Lanes are shown as the model returned them; a couple are
debatable (for example "Monitor collusion tests" landed in Evaluation).

## Architecture


```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    MSG[("MESSAGE<br/>agent + human messages")] --> UR["UNREVIEWED_RESTRICTED_READ<br/>dynamic table"]
    SES[("ENSEMBLE_SESSION<br/>supervised or not")] --> UR
    ACC[("DATA_ACCESS<br/>what each session read")] --> UR
    TAB[("DATA_TABLE<br/>PUBLIC / RESTRICTED")] --> UR
    UR --> OV["ENSEMBLE_OVERSIGHT<br/>dynamic table, per ensemble"]
    ENS[("ENSEMBLE<br/>200 ensembles, 16 jobs")] --> CL(["AI_CLASSIFY<br/>1 call per job"])
    CL --> JL[("JOB_LANE<br/>16 jobs to 4 lanes")]
    JL --> EL["ENSEMBLE_LABEL view"]
    OV --> APP["Next.js app<br/>local"]
    EL --> APP
    MSG --> APP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class CL ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class ACC,ENS,JL,MSG,SES,TAB table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class EL,OV,UR logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Run it

Prerequisites: a role that can create a schema in `COCO_DEMOS`, warehouse `COCO_DEMOS_WH`, and access
to Cortex AI functions (`AI_CLASSIFY`).

```bash
snow sql -f sql/01_fleet.sql      # the synthetic fleet (deterministic)
snow sql -f sql/02_oversight.sql  # dynamic tables + 16 AI_CLASSIFY calls
for f in tests/sql/*.sql; do snow sql -f "$f"; done   # each prints PASS
cd app && npm ci && npx vitest run && SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npx next dev
```

Open the app, press `→` to step through, `A` for the architecture, `⌘K` for actions, or add
`?tour=auto` to let it present itself.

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

From `samples/demos-built-with-coco/agent-fleet-xray`, run each file in order. Everything lands in the `COCO_DEMOS.AGENT_FLEET_XRAY` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_fleet.sql` | Creates the schema and a seeded synthetic fleet: researchers, 200 ensembles, sessions, ~34K messages, data tables and data reads |
| 2 | `sql/02_oversight.sql` | Creates the UNREVIEWED_RESTRICTED_READ and ENSEMBLE_OVERSIGHT dynamic tables, and JOB_LANE plus the ENSEMBLE_LABEL view (16 AI_CLASSIFY calls, one per job) |

```bash
cd agent-fleet-xray
snow sql -f sql/01_fleet.sql
snow sql -f sql/02_oversight.sql
```

Run 01, then 02.

### 5. Verify with the tests

```bash
for f in tests/sql/*.sql; do snow sql -f $f; done    # Every RESULT is PASS (4 files)
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npx vitest run    # 6 tests pass
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Outcome: reviewers reading a 10% sample of transcripts catch 2 of the 24 unsupervised sessions that read restricted data; one query catches all 24.
2. Hairball: every line is traffic between ensembles. Press Untangle and the same fleet regroups into the lanes AI_CLASSIFY gave each job, with only the risky reads still drawn.
3. Findings: each row is a session that read restricted data with no human in it, kept current by a dynamic table.
4. Label: describe a new ensemble; one AI_CLASSIFY call puts it in a lane live. Nothing is written.
5. Press A at any time for the architecture, or start the guided tour from the command menu (Cmd/Ctrl+K).

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.AGENT_FLEET_XRAY CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
