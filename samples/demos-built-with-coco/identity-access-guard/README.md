# Identity access guard

## Overview

An AI reviewer looks at 40 access grants at a fictional company and proposes KEEP, REVOKE or ESCALATE for each.
It does not get to act. A gate procedure decides what actually happens (admin access never gets revoked without a
person; a departed person's normal access always goes), and every decision is written to an audit log whose rows are
SHA2 hash-chained, so a quiet edit to history is caught by a plain SQL view.

![Identity access guard demo](identity-access-guard.gif)

**Measured in this build (synthetic data, one stored run):**
- AI_CLASSIFY alone matched the answer key on 32/40 grants; through the gate, 40/40.
- The AI proposed revoking 7 admin-level grants on its own; the gate sent all 7 to a person.
- Departed people still holding access after the gate: none.
- A rogue edit that turns one REVOKE into KEEP and recomputes that row's own hash is still flagged by AUDIT_CHAIN_CHECK (the next entry's link breaks).

Honest limit: the gate only overrides what it has a rule for. In a live check, AI_CLASSIFY said KEEP for an active admin
whose note said they had changed teams, and the gate kept it, because "active admin, proposal KEEP" passes the rule.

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
    AG[("ACCESS_GRANTS<br/>40 grants + answer key")] --> AC(["AI_CLASSIFY<br/>KEEP / REVOKE / ESCALATE"])
    AC --> AF[("ACCESS_FINDINGS<br/>AI proposals")]
    AF --> RG["REMEDIATE_GRANT procedure<br/>owner's rights gate"]
    RG --> AG
    RG --> AL[("AUDIT_LOG<br/>SHA2 hash chain")]
    AL --> CC["AUDIT_CHAIN_CHECK view<br/>re-checks every hash"]
    AL --> RB["ACCESS_RISK_BOARD dynamic table<br/>scoreboard"]
    RB --> APP["Next.js app<br/>local"]
  end
  classDef ai fill:#1d4ed8,stroke:#93c5fd,color:#ffffff,stroke-width:2px
  class AC ai
  classDef table fill:#334155,stroke:#94a3b8,color:#ffffff,stroke-width:2px
  class AF,AG,AL table
  classDef logic fill:#0f766e,stroke:#5eead4,color:#ffffff,stroke-width:2px
  class CC,RB,RG logic
  classDef gov fill:#b45309,stroke:#fcd34d,color:#ffffff,stroke-width:2px
  classDef app fill:#6d28d9,stroke:#c4b5fd,color:#ffffff,stroke-width:2px
  class APP app
```

**Legend:** blue pill = AI function call · grey cylinder = table · teal box = view, dynamic table, UDF or procedure · purple box = local app

## Platform features used
| Job | Feature chosen | Alternatives considered | Why | Docs |
| --- | --- | --- | --- | --- |
| Propose an action | AI_CLASSIFY with 3 described labels and a task_description | AI_COMPLETE with a JSON schema | The output is one label from a fixed set; the task-specific function fits | [ai_classify](https://docs.snowflake.com/en/sql-reference/functions/ai_classify) |
| Decide and write | Owner's-rights SQL procedure REMEDIATE_GRANT + SQL UDF GATE_DECISION | Letting the agent run UPDATE; row access policies | One write path the caller cannot bypass; the rule is deterministic SQL | [stored-procedures-rights](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-rights) |
| Make the audit tamper-evident | SHA2(PREV_HASH || PAYLOAD, 256) per row + AUDIT_CHAIN_CHECK view with LAG | Trusting table grants alone | Detects edits even by a role that can write the table | [sha2](https://docs.snowflake.com/en/sql-reference/functions/sha2) |
| Keep the score current (supporting cast) | Dynamic table ACCESS_RISK_BOARD, TARGET_LAG 1 minute | A plain view | Board refreshes after every gate run, tamper or reset | Dynamic tables |
| UI | Local Next.js app with the Stage Kit | Streamlit | House design; never deployed | - |

In production the agent's role would get only USAGE on REMEDIATE_GRANT and SELECT on findings, with no UPDATE on
ACCESS_GRANTS or AUDIT_LOG; that needs a separate role (see "Needs your approval" in the run report). This demo runs
as one role, so the hash chain is what proves the trail was not edited.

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

From `samples/demos-built-with-coco/identity-access-guard`, run each file in order. Everything lands in the `COCO_DEMOS.IDENTITY_ACCESS_GUARD` schema.

| Step | File | What it does |
| --- | --- | --- |
| 1 | `sql/01_schema.sql` | Creates the schema, grant tables, audit sequence and AUDIT_LOG |
| 2 | `sql/02_seed.sql` | Loads 40 synthetic access grants with an answer key (generated by 02_seed.py) |
| 3 | `sql/03_findings.sql` | Creates GRANT_TEXT and REVIEWER_LABEL and writes ACCESS_FINDINGS (40 AI_CLASSIFY calls) |
| 4 | `sql/04_gate.sql` | Creates the GATE_DECISION rule and the owner's-rights REMEDIATE_GRANT and RUN_REMEDIATION procedures |
| 5 | `sql/05_audit.sql` | Creates the AUDIT_CHAIN_CHECK view and the SIMULATE_TAMPER and RESET_AUDIT procedures |
| 6 | `sql/06_board.sql` | Creates the ACCESS_RISK_BOARD dynamic table (run after the workload) |

```bash
cd identity-access-guard
snow sql -f sql/01_schema.sql
snow sql -f sql/02_seed.sql
snow sql -f sql/03_findings.sql
snow sql -f sql/04_gate.sql
snow sql -f sql/05_audit.sql
snow sql -f sql/06_board.sql
```

Run 01 to 05, then the workload, then 06.

### 5. Run the workload

```bash
snow sql -q "CALL COCO_DEMOS.IDENTITY_ACCESS_GUARD.RUN_REMEDIATION()"
```

Sends all 40 AI findings through the gate and writes 40 hash-chained audit entries. 0 model calls.

### 6. Verify with the tests

```bash
for f in tests/sql/*.sql; do snow sql -f $f; done    # Every RESULT is PASS (7 assertions in 6 files)
```

### 7. Run the demo app (local only)

```bash
cd app
npm ci
cd app && npx vitest run    # 51 tests pass
SNOWFLAKE_WAREHOUSE=COCO_DEMOS_WH npm run dev
```

Open http://localhost:3000. The app reads your default Snowflake CLI connection (`~/.snowflake/connections.toml`); to use another profile, see "Local development" in `app/README.md`. It is a local demo app and is not deployed anywhere.

### 8. Try the app

With the app open at http://localhost:3000:

1. Outcome: the AI reviewer proposed 7 admin-level revokes on its own; the gate sent all 7 to a person. AI alone 32/40 correct, through the gate 40/40.
2. Grants: switch between 'AI acts alone' and 'Through the gate' and watch admin revokes go from 7 to 0.
3. Click any grant to compare what the AI proposed with what the gate decided, and why.
4. Audit: click 'Rogue edit: REVOKE -> KEEP'. The edited row even re-hashes itself, but the chain check flags the next entry. Click Reset to restore the trail.
5. Live: describe a grant; one AI_CLASSIFY call proposes an action and the same SQL gate rule decides. Nothing is written.

### 9. Clean up

```sql
DROP SCHEMA IF EXISTS COCO_DEMOS.IDENTITY_ACCESS_GUARD CASCADE;
```

Running the demo calls Cortex AI functions and models, which consume credits; the step notes above give the number of AI calls.
