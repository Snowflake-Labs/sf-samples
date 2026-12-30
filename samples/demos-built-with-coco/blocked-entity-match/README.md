# Blocked entity match: find duplicate records without asking a model about every pair

## Overview

Two systems (CRM and billing) describe the same business customers differently: `NORTHWIND TRADERS, PO Box 3381` vs
`Northwind Traders Inc., 410 Elliott Ave W`. Asking a model "same company?" about every pair of 60 records is
**1,770 calls**. This demo blocks first and asks second:

1. **AI_EMBED** once per record (60 calls).
2. **VECTOR_COSINE_SIMILARITY** + `ROW_NUMBER()` in plain SQL keep each record's 3 nearest neighbours: 1,770 pairs → **116**.
3. **AI_FILTER** decides only those 116 pairs.
4. A **dynamic table** grades everything against 42 known true pairs.

**Stored-run result (measured):** all **42 of 42** duplicate pairs found with **176 model calls** (10× fewer than 1,770),
**2 false merges**. Similarity alone, at its best cutoff (0.65, picked with the answers in hand), also finds all 42 but
merges **10** pairs of different companies, because lookalikes (Bluebird Dental Group vs Bluebird Dental Lab, Northwind
Traders vs Northwind Logistics) sit closer together than some real duplicates.

Tech story in one sentence: *one embedding per record and a top-K join in SQL shrink the semantic join to the pairs worth asking about.*

Data is synthetic: 60 records for 26 fictional companies of a fictional distributor, Larkspur Supply Co., including 5 lookalike pairs.

![Blocked entity match: find duplicate records without asking a model about every pair demo](blocked-entity-match.gif)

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
- [Caveats](#caveats)

## Architecture


```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryColor": "#1e293b", "primaryTextColor": "#f8fafc", "primaryBorderColor": "#64748b", "lineColor": "#94a3b8", "clusterBkg": "#0f172a", "clusterBorder": "#334155", "edgeLabelBackground": "#0f172a", "fontSize": "14px"}}}%%
flowchart TB
  subgraph canvas[" "]
    direction TB
    PR[("PARTY_RECORD<br/>60 records, 2 systems")] --> EM(["AI_EMBED<br/>60 calls"])
    EM --> RE[("RECORD_EMBEDDING<br/>VECTOR(FLOAT, 1024)")]
    RE --> PS["PAIR_SIMILARITY view<br/>1,770 pairs, 0 calls"]
    PS --> CP["CANDIDATE_PAIR view<br/>top-3 neighbours, 116 pairs"]
    CP --> AF(["AI_FILTER<br/>116 calls"])
    AF --> MD[("MATCH_DECISION<br/>yes/no per pair")]
    MD --> SB["MATCH_SCOREBOARD dynamic table<br/>graded in SQL"]
    GP[("GOLD_PAIR view<br/>42 true pairs")] --> SB
    SB --> APP["Next.js app<br/>local"]
    APP -.-> PL[("PROBE_LOG<br/>live probes")]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AF,EM ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class GP,MD,PL,PR,RE table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class CP,PS,SB logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Represent records for matching | AI_EMBED (`snowflake-arctic-embed-l-v2.0`) | Cortex Search service | 60 rows; a table of vectors is simpler and lets SQL see every pair | [ai_embed](https://docs.snowflake.com/en/sql-reference/functions/ai_embed) |
| Blocking (cheap candidate search) | VECTOR_COSINE_SIMILARITY + ROW_NUMBER | Cortex Search, string rules (soundex, zip) | Deterministic and free after embedding; ranks every pair in one query | [vector_cosine_similarity](https://docs.snowflake.com/en/sql-reference/functions/vector_cosine_similarity) |
| Same-company decision | AI_FILTER with PROMPT() over two columns | AI_COMPLETE with a score, AI_CLASSIFY | The output is yes/no, which is exactly AI_FILTER's job | [ai_filter](https://docs.snowflake.com/en/sql-reference/functions/ai_filter) |
| Naive comparison | AI_FILTER on every pair (not run; counted) | Running it | 1,770 calls is the cost the demo avoids; it is reported as a pair count, never as a measured accuracy | same |
| Grading and score (supporting cast) | Dynamic table `MATCH_SCOREBOARD`, `REFRESH_MODE = FULL` | A view | Keeps the scoreboard current when decisions or the cutoff change; REFRESH_MODE set explicitly per the best-practices page | [best-practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices) |
| Serve the UI | Local Next.js app (Stage Kit), never deployed | Streamlit | House design for the recorded demo | n/a |

Plain SQL does everything deterministic: similarity, ranking, grading. Model calls are only the 60 embeddings and the 116 yes/no decisions.

## Recreate this demo

Everything this demo needs is in this folder: SQL in `sql/`, tests in `tests/`, any Python in `src/`, and the local demo app in `app/`. All data is synthetic and created by the SQL below.

### 1. Prerequisites

- A Snowflake account with Cortex AI functions available in your region (or [cross-region inference](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference) enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on the `COCO_DEMOS` database
- Access to these models: `snowflake-arctic-embed-l-v2.0 (AI_EMBED)`, `AI_FILTER default model`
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

From `samples/demos-built-with-coco/blocked-entity-match`, run each file in order. Everything lands in the `COCO_DEMOS.BLOCKED_ENTITY_MATCH` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_and_records.sql` | Creates the schema and PARTY_RECORD with 60 synthetic records for 26 fictional companies from two systems, including 5 lookalike pairs (0 model calls) |
| 2 | `sql/02_embed_and_block.sql` | Creates RUN_LOG and RECORD_EMBEDDING (60 AI_EMBED calls), then the PAIR_SIMILARITY, NEIGHBOUR_RANK, CANDIDATE_PAIR (top-3 neighbours: 116 of 1,770 pairs) and GOLD_PAIR views |
| 3 | `sql/03_decide.sql` | Creates MATCH_DECISION with one AI_FILTER yes/no per candidate pair (116 model calls) |
| 4 | `sql/04_scoreboard.sql` | Creates DEMO_SETTING (similarity cutoff 0.65) and the MATCH_SCOREBOARD dynamic table grading 3 approaches against 42 true pairs (0 model calls) |
| 5 | `sql/05_probe_log.sql` | Creates PROBE_LOG, where the app writes live probes (0 model calls) |

```bash
cd blocked-entity-match
snow sql -f sql/01_schema_and_records.sql
snow sql -f sql/02_embed_and_block.sql
snow sql -f sql/03_decide.sql
snow sql -f sql/04_scoreboard.sql
snow sql -f sql/05_probe_log.sql
```

Run src/seed.py first only if you change the seed; sql/01 is already generated.

### 5. Verify with the tests

```bash
python3 tests/run_sql_tests.py    # 6/6 passed
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npx vitest run    # 46 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the stored run: 176 model calls instead of 1,770 found all 42 duplicate pairs with 2 false merges; similarity alone at its best cutoff made 10. Click any number for the MATCH_SCOREBOARD SQL.
2. Block first: drag K (neighbours kept per record) from 3 to 1. Only 35 pairs reach the model, but just 34 of 42 duplicates survive; at K = 3, 116 pairs keep all 42.
3. Lookalikes: move the similarity cutoff. At 0.75 similarity alone makes 2 false merges but misses 13 duplicates; at 0.65 it misses none and merges 10 different companies.
4. Click a lookalike pair such as B07-B09 (Bluebird Dental Group vs Bluebird Dental Laboratory, similarity 0.78) and drag the before/after: similarity would merge it, AI_FILTER said different.
5. Try a new record: run the misspelled Northwind sample. The trace shows 1 AI_EMBED, the 3 nearest records, then 3 AI_FILTER calls: both Northwind Traders records match and Northwind Logistics does not, in about 5 seconds, with 3 PROBE_LOG rows written. Reset log deletes only those rows.
6. How it works lists every object; press A anywhere for the architecture.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.BLOCKED_ENTITY_MATCH CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.

## Caveats
- Synthetic data, 60 records. The naive all-pairs row is a count of calls, not a run.
- The 0.65 cutoff for similarity alone was picked with the gold answers (best F1), so the baseline is as kind as possible.
- Blocking can only lose recall: at K = 1 eight true duplicates never reach the model. K is the knob to test on your data.
- AI_FILTER is not perfect: it merged both CEDAR AND PINE FURNITURE billing records with CedarPine Cabinets records (the 2 false merges), and in a live probe a lab record without its line of business was also matched to the dental group.
