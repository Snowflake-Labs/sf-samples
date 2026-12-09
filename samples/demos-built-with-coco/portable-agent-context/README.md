# Portable Agent Context

## Overview

Two different agents (a sales copilot on `claude-haiku-4-5`, a finance analyst on `openai-gpt-5-mini`) read **one governed context pack in place**: knowledge, skills, an artifact and a metric definition. Nothing is copied into either agent. Revoking an item is one INSERT; a row access policy removes it from every agent at the next query. Both agents read revenue from one semantic view, so they quote the same number.

**Tech story in one sentence:** a row access policy on the shared context table is the revocation switch for every agent at once.

![Portable Agent Context demo](portable-agent-context.gif)

## Contents

- [Result (eval run 2: 6 questions x 2 agents x before/after, 24 AI_COMPLETE calls)](#result-eval-run-2-6-questions-x-2-agents-x-beforeafter-24-ai_complete-calls)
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

## Result (eval run 2: 6 questions x 2 agents x before/after, 24 AI_COMPLETE calls)
| | Before revoke | After revoke |
|---|---|---|
| Answers that retrieved the stale 2025 refund rule | 8 / 12 | 0 / 12 |
| Answers that cited it | 1 / 12 | 0 / 12 |
| Distinct NET_REVENUE values quoted | 1 (544,564) | 1 (544,564) |
Avg model latency 1.5-2.1 s per answer. Data is synthetic (240 orders, 10 context items).

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    CI[("CONTEXT_ITEM<br/>shared pack + AI_EMBED")] --> RAP{{"CONTEXT_ACCESS<br/>row access policy"}}
    REV[("CONTEXT_REVOCATION<br/>table")] --> RAP
    RAP --> ASK["ASK_AGENT<br/>procedure"]
    SV["REVENUE_METRICS<br/>semantic view"] --> ASK
    PROF[("AGENT_PROFILE<br/>SALES_COPILOT, FINANCE_ANALYST")] --> ASK
    ASK --> AI(["AI_COMPLETE<br/>claude-haiku-4-5 or openai-gpt-5-mini"])
    AI --> ANS[("AGENT_ANSWER<br/>table")]
    ANS --> SC["PORTABILITY_SCORECARD<br/>view"]
    SC --> APP["Local Next.js app"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AI ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class ANS,CI,PROF,REV table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class ASK,SC,SV logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  class RAP gov
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · amber hexagon = policy or data metric function · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Store context | Table + VECTOR via AI_EMBED | Stage files, Cortex Search source | Small pack; vectors live with the rows the policy governs | [ai_similarity](https://docs.snowflake.com/en/sql-reference/functions/ai_similarity) |
| Retrieve | VECTOR_COSINE_SIMILARITY top-4 | Cortex Search service, AI_SIMILARITY | Runs on the policy-protected table, so revocation applies at query time (a search index refreshes on its own lag) | same |
| Govern / revoke (supporting cast) | Row access policy + mapping table | Per-agent copies, grants per role | One switch for all agents, no grants needed, enforced by the platform | [security-row-using](https://docs.snowflake.com/en/user-guide/security-row-using) |
| Governed metric | Semantic view REVENUE_METRICS | Hard-coded SQL per agent | One definition every agent queries | [querying](https://docs.snowflake.com/en/user-guide/views-semantic/querying) |
| Call a model | AI_COMPLETE structured outputs, temperature 0 | AI_CLASSIFY / AI_EXTRACT | Output is a free-form answer plus a cited-ids array; no task-specific function returns that | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Orchestrate | Snowflake Scripting procedures | Cortex Agents | Fewest moving parts; both "agents" share one turn procedure | [stored-procedures-snowflake-scripting](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-snowflake-scripting) |
| UI | Local Next.js (snowflake-apps template), not deployed | - | Recorded for video only | - |

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-4-5`, `openai-gpt-5-mini`, `snowflake-arctic-embed-l-v2.0`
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

From `samples/demos-built-with-coco/portable-agent-context`, run each file in order. Everything lands in the `COCO_DEMOS.PORTABLE_AGENT_CONTEXT` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_seed.sql` | Schema, synthetic sales orders, two agent profiles, the shared context pack, revocations and eval questions |
| 2 | `sql/02_governance_and_metric.sql` | The CONTEXT_ACCESS row access policy (revoked items disappear for every agent) and the REVENUE_METRICS semantic view |
| 3 | `sql/03_agent_and_eval.sql` | The ASK_AGENT and RUN_EVAL procedures and the PORTABILITY_SCORECARD view |

```bash
cd portable-agent-context
snow sql -f sql/01_schema_and_seed.sql
snow sql -f sql/02_governance_and_metric.sql
snow sql -f sql/03_agent_and_eval.sql
```

### 5. Run the workload

```bash
snow sql -q "CALL COCO_DEMOS.PORTABLE_AGENT_CONTEXT.RUN_EVAL()"
```

6 questions x 2 agents, before and after a revocation: 24 AI_COMPLETE calls.

### 6. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # 5 tests pass
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 10 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. The KPIs compare before and after one revocation: answers using the stale rule drop from 8/12 to 0/12, and both agents report one NET_REVENUE value.
2. Click `K-REFUND-OLD` to see the stale rule. Ask both agents "Do refunds issued last week count...?" and note `K-REFUND-OLD` in both retrieval lists.
3. Click **Revoke** on `K-REFUND-OLD`. **Show me the code** shows one INSERT into CONTEXT_REVOCATION.
4. Ask again: neither agent retrieves it, and the item shows as hidden by the CONTEXT_ACCESS policy.
5. Open **How it works** for the diagram and the three-line policy. **Reset** restores the demo.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.PORTABLE_AGENT_CONTEXT CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
