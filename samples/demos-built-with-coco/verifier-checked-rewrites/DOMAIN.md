# Domain: verifier-checked query rewrites

**Bounded context:** Query Rewrite Review. A model proposes a faster rewrite of a slow analytics query and claims it is equivalent. A deterministic verifier, not the model, decides whether the rewrite may ship.

## Ubiquitous language
- **Original query**: a slow, trusted SELECT over the order data (`ORIGINAL_QUERIES`).
- **Trap**: the SQL semantics that makes a naive rewrite wrong (NULLs in NOT IN, duplicate fan-out, LEFT JOIN filters, timestamp bounds...).
- **Rewrite proposal**: the model's candidate SQL plus its claim (`claims_equivalent`) and reason (`REWRITE_PROPOSALS`).
- **Verdict**: the verifier's result: `SAME` (identical row count and order-free HASH_AGG over every row, and 0 rows in a symmetric EXCEPT) or `DIFFERS`, or `REJECTED` (not a read-only single SELECT) (`VERDICTS`).
- **False claim**: the model said equivalent, the verifier said DIFFERS.
- **Shippable rewrite**: verdict SAME.

## Entities / value objects / aggregates
- Aggregate **Review** = one original query + its proposals + their verdicts.
- Entity **RewriteProposal** (id, query_id, model, sql, claim, reason).
- Value object **ResultFingerprint** (row_count, HASH_AGG).
- Entity **Verdict** (proposal_id, original fingerprint, rewrite fingerprint, diff_rows, status, ms).

## Domain events
- `RewriteProposed` -> row in REWRITE_PROPOSALS (AI_COMPLETE structured output).
- `RewriteVerified` -> row in VERDICTS (procedure VERIFY_PROPOSAL).
- `ScoreboardRefreshed` -> dynamic table REVIEW_SCOREBOARD.

## Mapping to Snowflake (schema COCO_DEMOS.VERIFIER_CHECKED_REWRITES)
| Domain term | Object |
| --- | --- |
| Order data | tables CUSTOMERS, ORDERS |
| Original query | table ORIGINAL_QUERIES |
| Rewrite proposal | table REWRITE_PROPOSALS (AI_COMPLETE, claude-haiku-4-5 and openai-gpt-5.4-nano) |
| Verifier | procedure VERIFY_PROPOSAL, function IS_READ_ONLY_SELECT |
| Verdict | table VERDICTS |
| Scoreboard | dynamic table REVIEW_SCOREBOARD |
