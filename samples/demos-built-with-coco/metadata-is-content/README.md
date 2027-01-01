# Metadata is content

## Overview

Product teams often send "just metadata" about user sessions to outside vendors (fraud, analytics, support tools): chat titles, page URLs, city. This demo measures what that metadata actually says about people, then builds an export contract that fixes it, all inside Snowflake.

![Metadata is content demo](metadata-is-content.gif)

**Result on 40 synthetic sessions from a fictional chat app (Lumen Chat):**

| Export contract | Records that give a person away (AI_FILTER) |
| --- | --- |
| Send it as is (title, full URL, city) | 21 of 40 |
| Swap revealing titles for a topic label (`[HEALTH TOPIC]`) | 22 of 40 |
| Withhold revealing titles, redact the rest, drop query strings and city | 0 of 40 |

The surprise: the obvious fix, replacing a sensitive title with its category, leaked one more record than sending everything. The label *is* the sensitive fact.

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
    SM[("SESSION_METADATA<br/>40 sessions")] --> SC(["AI_CLASSIFY + AI_REDACT<br/>80 calls"])
    SC --> MF[("METADATA_FINDINGS<br/>topic, redacted title")]
    MF --> VF["VENDOR_FEED dynamic table<br/>export contract, 0 calls"]
    SM --> VF
    VF --> AF(["AI_FILTER<br/>leak check, 120 calls"])
    SM --> AF
    AF --> LC[("LEAK_CHECKS<br/>raw, label, feed")]
    LC --> SB["EXPORT_SCOREBOARD view<br/>21 / 22 / 0 leaks"]
    SB --> APP["Next.js app<br/>local"]
    APP -.-> PL[("PROBE_LOG<br/>live checks")]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AF,SC ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class LC,MF,PL,SM table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class SB,VF logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used

| Job | Feature chosen | Alternatives considered | Why | Docs followed |
| --- | --- | --- | --- | --- |
| Name the topic a title reveals | AI_CLASSIFY with labelled categories | AI_COMPLETE prompt | Output is a label; the task-specific function fits | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Remove personal details | AI_REDACT (redact mode) | Regex, AI_COMPLETE | Built for PII detection and redaction | [ai_redact](https://docs.snowflake.com/en/sql-reference/functions/ai_redact) |
| Apply the export contract | Dynamic table with IFF + PARSE_URL | A view, a task | Deterministic rule in plain SQL, 0 model calls, kept current | [dynamic-tables-about](https://docs.snowflake.com/en/user-guide/dynamic-tables-about) |
| Check for leaks | AI_FILTER with PROMPT() | AI_COMPLETE judge | Output is yes/no per record | [ai_filter](https://docs.snowflake.com/en/sql-reference/functions/ai_filter) |
| Score | View over LEAK_CHECKS | Dynamic table | Tiny, read-only aggregate | — |
| UI | Local Next.js app (Stage Kit), never deployed | Streamlit | House design for the video | — |

**Supporting cast:** the `VENDOR_FEED` dynamic table is the export contract itself; removing it removes the fix the demo proves.

AI calls: 80 (scan) + 120 (leak checks) = 200 for the stored run; 4 per live check in the app.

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

From `samples/demos-built-with-coco/metadata-is-content`, run each file in order. Everything lands in the `COCO_DEMOS.METADATA_IS_CONTENT` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema_seed.sql` | Creates the schema, SESSION_METADATA and SESSION_METADATA_SEED with 40 synthetic chat sessions from a fictional app (title, URL with query string, city, country; 0 model calls) |
| 2 | `sql/02_findings.sql` | Creates METADATA_FINDINGS: AI_CLASSIFY names the topic each title gives away and AI_REDACT removes personal details (80 model calls) |
| 3 | `sql/03_vendor_feed.sql` | Creates the VENDOR_FEED dynamic table with the first export contract: revealing titles become a topic label, query strings and city dropped (0 model calls) |
| 4 | `sql/04_leak_checks.sql` | Creates LEAK_CHECKS and EXPORT_SCOREBOARD: one AI_FILTER leak verdict per raw record and per label-contract record (80 model calls) |
| 5 | `sql/05_withhold_contract.sql` | Keeps the label results as stage 'label', replaces VENDOR_FEED with the withhold contract, and checks it with AI_FILTER (40 model calls) |
| 6 | `sql/06_probe_log.sql` | Creates PROBE_LOG, where the app writes live checks (0 model calls) |

```bash
cd metadata-is-content
snow sql --enable-templating NONE -f sql/01_schema_seed.sql
snow sql --enable-templating NONE -f sql/02_findings.sql
snow sql --enable-templating NONE -f sql/03_vendor_feed.sql
snow sql --enable-templating NONE -f sql/04_leak_checks.sql
snow sql --enable-templating NONE -f sql/05_withhold_contract.sql
snow sql --enable-templating NONE -f sql/06_probe_log.sql
```

Run the files once, in order, on a fresh schema. The seed URLs contain & characters, so templating must be off.

### 5. Verify with the tests

```bash
bash tests/run_sql_tests.sh    # SQL tests: 8/8
```

### 6. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npx vitest run    # 35 passed
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 7. Try the app

With the app open at http://localhost:3000:

1. Stop 1 shows the stored run: 21 of 40 raw metadata records give a person away, the topic-label fix leaked 22, and the withhold contract leaked 0. Click any number for the EXPORT_SCOREBOARD SQL.
2. Open a record: click session 10 (a doctor's name and phone number in a chat title) or session 1 (an email in a URL query string) and drag the before/after to see what the vendor got and gets now.
3. A topic label is still a leak: switch the export contract between Send it as is (21 leaks), Swap titles for a topic label (22) and Withhold revealing titles (0); the bars show leaks by topic.
4. Check your own record: run sample 1 (an insulin refill with a doctor's name and an email in the URL). AI_CLASSIFY says health, the contract withholds the title and drops the query string, and two AI_FILTER calls mark the raw record a leak and the feed safe: 4 model calls, 7 to 53 seconds in my runs, 1 PROBE_LOG row. Reset log deletes only those rows.
5. How it works lists every object; press A anywhere for the architecture.

### 8. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.METADATA_IS_CONTENT CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.

## Caveats

Synthetic data (40 rows). Leak verdicts come from one AI_FILTER pass, a model judgment rather than ground truth; AI_CLASSIFY was conservative (it called a wedding toast "family"), and AI_REDACT over-redacted two city names as addresses. The app is never deployed.
