# Search smuggling audit

## Overview

Research agents sometimes bake the answer they expect into the search query ("minimum TLS version 1.2 public endpoints").
When the knowledge base holds an old and a new edition of the same document, that query pulls the edition that agrees with the guess.
This demo audits the **queries** an agent writes, not just its answers, and shows the built-in fix.

**Tech story in one sentence:** one INSERT...SELECT with AI_COMPLETE writes each agent's query, AI_FILTER flags the ones that smuggle an answer, and a Cortex Search `IS_CURRENT` filter decides which edition the agent reads.

![Search smuggling audit demo](search-smuggling-audit.gif)

## Contents

- [What it measured](#what-it-measured)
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
- [Build notes](#build-notes)

## What it measured
16 policy questions; 40 docs: for each question a 2026 (current) and a 2021 (outdated) handbook edition with the **same template**, only the year and value differ, plus 8 unrelated docs. Model: claude-haiku-5-5, temperature 0.

| Agent strategy | AI_FILTER: smuggled | Current doc ranked first (no filter) | With IS_CURRENT filter |
|---|---|---|---|
| Answer-first (guess, then search for the guess) | 15/16 | 2/16 | 16/16 |
| Evidence-first (question terms only) | 0/16 | 4/16 | 16/16 |

By AI_FILTER verdict: smuggled queries put the current doc first 2/15 times, clean queries 4/17.
Honest reading: smuggling made retrieval worse (14/16 answer-first queries read the 2021 edition first), but clean queries alone did not fix it either, because the two editions look alike. The fix that worked 32/32 is metadata: a Cortex Search attribute filter on `IS_CURRENT`. The answer-first prompt explicitly asks the agent to include its guess (the failure mode under test); with a softer "confirm your guess" prompt, 4/16 queries smuggled a value (first attempt, recorded in the build notes).

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    RQ[("RESEARCH_QUESTION<br/>16 questions")] --> WR(["AI_COMPLETE<br/>claude-haiku-5-5, JSON guess + query"])
    WR --> FL(["AI_FILTER<br/>does the query smuggle an answer?"])
    FL --> ASQ[("AGENT_SEARCH_QUERY<br/>32 queries")]
    KB[("KB_DOCUMENT<br/>40 docs, 2021 and 2026 editions")] --> KS(["KB_SEARCH<br/>Cortex Search service, IS_CURRENT attribute"])
    ASQ --> KS
    KS --> RO[("RETRIEVAL_OUTCOME<br/>top 5, with and without the filter")]
    RO --> SB["SMUGGLING_SCOREBOARD<br/>dynamic table"]
    RO --> SV["SMUGGLED_VS_CLEAN<br/>view"]
    SB --> APP["Local Next.js app"]
    SV --> APP
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class FL,KS,WR ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class ASQ,KB,RO,RQ table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class SB,SV logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs followed |
|---|---|---|---|---|
| Write the agent's search query | AI_COMPLETE with structured outputs (claude-haiku-5-5) | AI_EXTRACT, Cortex Agent | Free-form generation of a query plus its guess; JSON schema keeps the output parseable. No task-specific function writes queries. | [ai_complete-structured-outputs](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-structured-outputs) |
| Judge "does this query smuggle an answer?" | AI_FILTER | AI_CLASSIFY, AI_COMPLETE grader | A yes/no judgment, so AI_FILTER is the task-specific fit | [ai_filter](https://docs.snowflake.com/en/sql-reference/functions/ai_filter) |
| Retrieve evidence | Cortex Search service KB_SEARCH, `@eq` filter on IS_CURRENT | AI_EMBED + AI_SIMILARITY | Managed hybrid retrieval with attribute filters, built for this job | [create-cortex-search](https://docs.snowflake.com/en/sql-reference/sql/create-cortex-search) , [query-cortex-search-service](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-search/query-cortex-search-service) |
| Grade retrieval | plain Python/SQL (gold rank) | AI judge | Deterministic | - |
| Keep the scoreboard current (supporting cast) | Dynamic table SMUGGLING_SCOREBOARD, TARGET_LAG 1 minute | view, task | Re-running queries or retrieval updates the scoreboard with no orchestration | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Call from the app | SQL over the Snowflake driver (server-side routes), SEARCH_PREVIEW with a bound JSON request | Cortex Search REST query API | Fewest moving parts for a local UI; same service | query-cortex-search-service page |

Cost: X-Small warehouse COCO_DEMOS_WH; 64 AI calls per full run (32 AI_COMPLETE + 32 AI_FILTER); 192 AI calls in total during the build (3 runs while fixing the corpus and prompt). Each "Ask both agents" click makes 4 AI calls.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `claude-haiku-5-5`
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

From `samples/demos-built-with-coco/search-smuggling-audit`, run each file in order. Everything lands in the `COCO_DEMOS.SEARCH_SMUGGLING_AUDIT` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Schema and the KB_DOCUMENT, RESEARCH_QUESTION, AGENT_SEARCH_QUERY and RETRIEVAL_OUTCOME tables |
| 2 | `sql/02_seed.sql` | 40 synthetic docs (a 2026 and a 2021 edition with the same template for each of 16 topics, plus 8 unrelated docs) and 16 policy questions |
| 3 | `sql/03_search_service.sql` | The KB_SEARCH Cortex Search service with TOPIC and IS_CURRENT attributes |
| 4 | `sql/04_write_queries.sql` | One INSERT...SELECT where AI_COMPLETE writes each agent's guess and query and AI_FILTER flags the queries that smuggle an answer: 64 AI calls |
| 5 | `sql/05_scoreboard.sql` | The SMUGGLED_VS_CLEAN view and the SMUGGLING_SCOREBOARD dynamic table |

```bash
cd search-smuggling-audit
snow sql --enable-templating NONE -f sql/01_schema.sql
snow sql --enable-templating NONE -f sql/02_seed.sql
snow sql --enable-templating NONE -f sql/03_search_service.sql
snow sql --enable-templating NONE -f sql/04_write_queries.sql
snow sql --enable-templating NONE -f sql/05_scoreboard.sql
```

`--enable-templating NONE` is needed because the seed and query text contain `&`. `src/make_seed.py` generates `sql/02_seed.sql`; the folder already contains its output, so you only need it to change the data. Wait until the KB_SEARCH service finishes its first build (`SHOW CORTEX SEARCH SERVICES IN SCHEMA COCO_DEMOS.SEARCH_SMUGGLING_AUDIT`) before the workload step.

### 5. Run the workload

```bash
python3 src/run_retrieval.py
```

Runs each of the 32 queries against KB_SEARCH with and without the IS_CURRENT filter (64 Cortex Search queries) and records where the current edition ranks. The scoreboard is a dynamic table with a 1-minute target lag, so it picks up the new rows on its own.

### 6. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # 7 tests, each prints PASS
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
npx vitest run    # 9 tests
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. The Results tab compares two agents on the same 16 questions. AI_FILTER flagged 15 of 16 answer-first queries as smuggling a guess, and only 2 of 16 put the current document first.
2. Click the TLS row to see the guess (TLS 1.2), the query it wrote, and the top documents: the 2021 edition comes first.
3. Turn on the **IS_CURRENT filter**: both agents jump to 16 of 16 current documents first.
4. In **Try it**, ask "What are the payment terms on customer invoices?" and click **Ask both agents** (4 AI calls). The answer-first query includes "net 30", AI_FILTER flags it, and Cortex Search returns the 2021 edition first; with the filter on, the 2026 edition (net 45) wins.
5. **Show me the code** shows the single statement with AI_COMPLETE and AI_FILTER, with the bound values filled in.
6. Open **How it works** for the diagram from RESEARCH_QUESTION to SMUGGLING_SCOREBOARD.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.SEARCH_SMUGGLING_AUDIT CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.

## Build notes
- TDD: SQL RED run in tests/RED_RUN.txt (0/6, schema missing); test 07 (filter fix) was added together with the filter and was never run red. App RED run in tests/APP_RED_RUN.txt (views test failed: component missing). The domain tests passed on their first run because lib/domain.ts was written just before them.
- The corpus went through three versions: (1) keyword-stuffed outdated FAQs won for every query; (2) richer current docs won for every query; (3) the final same-template editions, so only the year and value differ. Test 06 was changed from top-3 to top-1 because with two docs per topic top-3 was always a hit.
- The sandbox reset once during the final video encode (after all takes were saved); the clip was rebuilt from the saved takes with video/work/build.sh. The sf-samples PR was skipped for time on.
