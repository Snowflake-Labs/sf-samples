# Demos built with CoCo

I take an idea from AI news or a new Snowflake release, build it in Snowflake with CoCo ([Cortex Code](https://docs.snowflake.com/en/user-guide/cortex-code/cortex-code)), and measure what actually happens. Each demo here is the full build: the SQL, the tests, and a local app you can run yourself. All data is synthetic, and every number in a README comes from a real run.

| Demo | What it shows | Snowflake features |
|------|---------------|--------------------|
| [migration-equivalence](migration-equivalence) | AIM (SnowConvert AI) converts 12 SQL Server queries to Snowflake SQL; an executable equivalence check finds 12/12 run but 8/12 give the same answer, catches the 2 differences AIM warned about and the 2 it did not, and grades two AI_COMPLETE prompts the same way | AIM / SnowConvert AI (preview in Cortex Code), Snowflake Scripting procedures, SQL UDF guard, dynamic tables, AI_COMPLETE structured outputs (comparison) |
| [agent-team-scaling](agent-team-scaling) | One agent vs a 40-agent team on 40 independent tasks with an answer key: real per-call AI_EXTRACT latency, team-size timelines, and one set-based SELECT that runs all 40 at once (69.3 s sequential vs 2.9 s, 40/40 correct both ways) | AI_EXTRACT, dynamic table, Snowflake Scripting procedures, view, Next.js app |
| [batched-decisions](batched-decisions) | Eight yes/no routing decisions per support ticket in one AI_COMPLETE structured-output call instead of one AI_FILTER call per question: 24 model calls instead of 192, graded in plain SQL | AI_COMPLETE structured outputs, AI_FILTER, dynamic tables |
| [composable-semantic-layer](composable-semantic-layer) | Define net revenue once in a semantic view, IMPORTS it into finance and sales views, and watch a copy-pasted view drift | Composable semantic views (IMPORTS), SEMANTIC_VIEW queries, Cortex Analyst REST API, data metric functions |
| [search-smuggling-audit](search-smuggling-audit) | Audit the search queries an agent writes: answer-first queries smuggle the guess and pull the outdated doc; a Cortex Search attribute filter fixes it | AI_COMPLETE with structured output, AI_FILTER, Cortex Search attribute filters, dynamic tables |
| [midnight-pager](midnight-pager) | A Strands Harness agent triages a revenue incident from read-only Snowflake data and hands the fix to the data team | Strands Harness (open source), Cortex REST API, Python stored procedures, views |
| [ledger-proposals](ledger-proposals) | The AI proposes a ledger account; only the owner's approval posts it | AI_CLASSIFY, stored procedures, dynamic tables |
| [portable-agent-context](portable-agent-context) | Two agents read one governed context pack; one revoke removes an item for both | Row access policies, semantic views, AI_COMPLETE |
| [instruction-override-audit](instruction-override-audit) | Do models follow the system-prompt rule or the user pushing against it? | AI_COMPLETE, SQL UDFs, dynamic tables |
| [agent-ticket-desk](agent-ticket-desk) | Merge duplicate agent reports into tickets and hand out work one claim at a time | AI_CLASSIFY, AI_EMBED, vector similarity, dynamic tables |
| [cross-lab-router](cross-lab-router) | Route each request to the cheapest capable model, counting the router's own cost | AI_CLASSIFY, AI_COMPLETE, CORTEX_AI_FUNCTIONS_USAGE_HISTORY, dynamic tables |
| [retry-budget-leaderboard](retry-budget-leaderboard) | Does trying again beat a bigger model? pass@k across 3 models, graded in SQL | AI_COMPLETE, SQL UDFs, dynamic tables |
| [quantum-crypto-inventory](quantum-crypto-inventory) | Classify crypto config and code by algorithm and find post-quantum exposure | AI_CLASSIFY, dynamic tables, data metric functions |
| [mid-task-fact-gate](mid-task-fact-gate) | Gate an agent's action on the latest approved facts when they change mid-task | AI_COMPLETE with structured output, SQL UDFs, dynamic tables |
| [agent-run-compiler](agent-run-compiler) | Compile repeated agent runs into a typed workflow, then replace the agent with deterministic SQL | AI_COMPLETE with structured output, SQL UDFs, stored procedures |
| [trace-outcomes](trace-outcomes) | Agent traces are just rows: join OpenTelemetry-shaped spans to ticket outcomes to see which patterns lead to reopens | VARIANT, AI_CLASSIFY, dynamic tables |

Related: [multi-player-ai-incident-room](../multi-player-ai-incident-room), people and Cortex Agents triaging a broken pipeline together.

## Getting started

1. Clone just this folder:
   ```bash
   git clone --filter=blob:none --sparse https://github.com/Snowflake-Labs/sf-samples.git
   cd sf-samples && git sparse-checkout set samples/demos-built-with-coco && cd samples/demos-built-with-coco
   ```
2. Run [`setup.sql`](setup.sql) once (`snow sql -f setup.sql`). It creates the `COCO_DEMOS` database and an X-Small `COCO_DEMOS_WH` warehouse that every demo uses.
3. Open a demo's folder and follow its **Recreate this demo** section: prerequisites, the SQL files in order, the workload, the tests, the local app, and cleanup.

## Requirements

- A Snowflake account with Cortex AI available in your region (or cross-region inference enabled)
- A role with the `SNOWFLAKE.CORTEX_USER` database role and `CREATE SCHEMA` on `COCO_DEMOS`; some demos need specific models or extra privileges, listed in their README
- The [Snowflake CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/index) (`snow`) with a configured default connection
- Node.js 20+ for the apps; Python 3.10+ for demos with Python scripts or tests

Running a demo calls Cortex AI functions and models, which consume credits. Each README gives the number of AI calls.

## Cleanup

To remove one demo, run the **Clean up** step in its README, which drops that demo's schema. To remove all demos, the database and the warehouse:

```sql
DROP DATABASE COCO_DEMOS;
DROP WAREHOUSE COCO_DEMOS_WH;
```

## About

Designed and Orchestrated by [Dash](https://www.linkedin.com/in/dash-desai/) | Built with [CoCo](https://github.com/snowflake-coco)
