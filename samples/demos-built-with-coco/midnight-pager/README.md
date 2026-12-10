# Midnight Pager

## Overview

At 03:00 the exec revenue dashboard shows revenue down 38% overnight, and the board pre-read ships at 10:00. Real drop, or bad data? An incident-response agent built on **Strands Harness**, the open-source agent harness from the Strands Agents project, investigates: it reads the runbook, logs and a PR diff, queries the finance tables in Snowflake (read-only), delegates an independent reconciliation to a subagent, posts stakeholder updates, and opens a handoff for the finance data team, who fix the model in CoCo.

**Tech story:** one `create_harness()` call with three custom tools; Snowflake holds the data the agent may only read, serves the model through the Cortex REST API, and keeps the incident record.

![Midnight Pager demo](midnight-pager.gif)

**Measured:** on the recorded run the agent made 24 tool calls (12 Snowflake queries, 1 subagent delegation), posted 3 status updates and opened 1 handoff in about 4 minutes. It traced all 734 missing orders (EUR 299, GBP 286, JPY 149) to one join.

## Contents

- [Measured results (1 synthetic incident, 14,010 orders, recorded run)](#measured-results-1-synthetic-incident-14010-orders-recorded-run)
- [Architecture](#architecture)
- [Platform features used](#platform-features-used)
- [Notes](#notes)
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

## Measured results (1 synthetic incident, 14,010 orders, recorded run)

| What | Result |
|---|---|
| Verdict | Data issue, not a real revenue drop |
| Root cause found | PR #482 changed `FCT_REVENUE`'s FX join from LEFT to INNER on the night the FX vendor delivered only USD and CAD rates |
| Orders the agent found missing | 734 of 1,965 on 2026-12-02 (EUR 299, GBP 286, JPY 149), matching the `REVENUE_GAP` view |
| Impact the agent reported | $48,510.10 USD, priced at the prior day's (2026-12-01) FX rates; EMEA missing entirely, APAC reduced |
| Tool calls | 24: 12 Snowflake queries, 1 subagent, 3 status updates, 1 handoff, file reads and shell |
| Writes to finance data | 0 (`tests/sql/03_agent_run.sql` checks the order count after the run) |
| Wall time | About 4 minutes |

Runs vary: an earlier run of the same incident took 41 tool calls and 26 queries and reached the same root cause and the same $48,510.10.

## Architecture


```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    SEED["SEED_INCIDENT<br/>procedure"] --> RO[("RAW_ORDERS")]
    SEED --> FX[("FX_RATES")]
    SEED --> FCT[("FCT_REVENUE<br/>built with the bad join")]
    RO --> GAP["REVENUE_GAP<br/>view"]
    FX --> GAP
    RO --> AG(["Strands Harness agent<br/>src/pager.py, read-only SQL"])
    FX --> AG
    FCT --> AG
    LLM(["Cortex REST API<br/>openai-gpt-5"]) -.-> AG
    AG --> ST[("INCIDENT_STATUS")]
    AG --> HO[("DATA_TEAM_HANDOFFS<br/>picked up in CoCo")]
    GAP --> APP["Local Next.js app"]
    ST --> APP
    HO --> APP
    APP -.-> AG
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AG,LLM ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class FCT,FX,HO,RO,ST table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class GAP,SEED logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Agent loop, tools, subagents | Strands Harness `create_harness()` (open source) | A hand-written loop on the Strands Harness SDK | Assembled defaults (built-in tools, subagent, context management); every default overridable | [Strands harness](https://strandsagents.com/docs/user-guide/harness/) |
| Call a model | Cortex REST API, Chat Completions (`openai-gpt-5`) | AI_COMPLETE from SQL | The harness needs a chat model with tool calling; the OpenAI-compatible endpoint plugs in as a Strands `OpenAIModel` | [cortex-rest-api](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-rest-api) |
| Authenticate the model calls | Programmatic access token | Key-pair JWT, OAuth | The Cortex REST API quickstart's documented method; never stored in code | [programmatic-access-tokens](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens) |
| Seed the incident | Python stored procedure `SEED_INCIDENT()` | A local loader script | Same deterministic generator inside Snowflake; one CALL resets the demo, also from the app | [stored-procedures-python](https://docs.snowflake.com/en/developer-guide/stored-procedure/python/procedure-python-overview) |
| Independent check (supporting cast) | View `REVENUE_GAP` | Trusting the agent's numbers | The app and the tests read the true gap straight from the data, so the agent's answer can be checked | - |
| Keep the incident record | Tables `INCIDENT_STATUS`, `DATA_TEAM_HANDOFFS` | Chat messages | Stakeholders, the app and the data team read the same rows; they are the agent's only writes | - |

## Notes

- **Least privilege.** `is_read_only()` in `src/pager.py` accepts one SELECT or WITH statement, but it is a guardrail, not a security boundary. For real use, run the agent as a role with SELECT on `RAW_ORDERS`, `FX_RATES` and `FCT_REVENUE` and INSERT on `INCIDENT_STATUS` and `DATA_TEAM_HANDOFFS` only.
- **Model choice.** The demo uses `openai-gpt-5`. Through the Chat Completions endpoint, the Claude models tried here returned an empty reply after a tool result, so the agent loop stopped early.
- **What the agent can touch.** Its built-in tools are `shell`, `read`, `write` and `subagent` (no `edit`, no web access). It writes one file, `out/POSTMORTEM.md`.
- **Ops evidence** (logs, PR diff, Slack export, runbook) is synthetic and lives in `incident/`.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `openai-gpt-5`
- A [programmatic access token](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens) for the Cortex REST API, exported as `SNOWFLAKE_PAT` in the shell you run the agent and the app from
- The Python packages in `requirements.txt` (`pip install -r requirements.txt`), including `strands-harness`; if they live in a virtual environment, set `PYTHON` to its interpreter before starting the app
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

From `samples/demos-built-with-coco/midnight-pager`, run each file in order. Everything lands in the `COCO_DEMOS.MIDNIGHT_PAGER` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_setup.sql` | Schema, the finance tables (RAW_ORDERS, FX_RATES, FCT_REVENUE), the incident record tables (INCIDENT_STATUS, DATA_TEAM_HANDOFFS) and the REVENUE_GAP view |
| 2 | `sql/02_seed.sql` | The SEED_INCIDENT() Python procedure and one CALL: 14,010 synthetic orders, 32 FX rows with EUR, GBP and JPY missing for 2026-12-02, and FCT_REVENUE built with the bad INNER JOIN (no AI calls) |

```bash
cd midnight-pager
snow sql -f sql/01_setup.sql
snow sql -f sql/02_seed.sql
```

To reset the demo at any time, run `CALL COCO_DEMOS.MIDNIGHT_PAGER.SEED_INCIDENT();` or click **Reset incident** in the app.

### 5. Run the workload

```bash
export SNOWFLAKE_PAT=<your programmatic access token>
python3 src/pager.py
```

One agent run takes a few minutes and makes one `openai-gpt-5` Chat Completions call per agent step (the recorded run made 24 tool calls). It posts status updates, opens a handoff and writes `out/POSTMORTEM.md`. You can also start it from the app.

### 6. Verify with the tests

```bash
for f in tests/sql/*.sql; do snow sql -f "$f"; done    # each file returns 0 rows when it passes; 03_agent_run.sql needs one agent run first
python3 -m pytest -q tests/python    # Python unit tests
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 11 tests pass
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. Before any run, the **Orders missing on 12-02** KPI reads 734 (EUR 299, GBP 286, JPY 149), straight from the `REVENUE_GAP` view.
2. Click **Trigger the 3 a.m. page**. The agent's tool calls stream into the timeline and its status updates appear as rows land in `INCIDENT_STATUS`; the recorded run ended at 24 tool calls, 12 Snowflake queries and 3 status updates.
3. Click any **Snowflake SQL** step to see the exact read-only query the agent ran.
4. Open **Handoff to the data team**: root cause (PR #482's INNER JOIN on the night only USD and CAD rates arrived), 734 dropped orders, about $48.51k at prior-day FX, the requested fix and the agent's evidence SQL.
5. Open **Final report** and **POSTMORTEM.md** for the agent's write-up, then **How it works** for the six-box flow and the `create_harness()` call.
6. Click **Reset incident** to call `SEED_INCIDENT()` and run it again. Across 3 runs so far, the agent took 24 to 41 tool calls but reached the same root cause and the same $48,510.10 each time.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.MIDNIGHT_PAGER CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
