# Domain: Portable Agent Context

**Bounded context:** one governed *context pack* (knowledge, skills, metric definitions) that several different agents read in place. Nothing is copied into an agent; revoking an item removes it from every agent at the next query.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Context pack | A named bundle of context items shared across agents (`CONTEXT_ITEM.PACK`) |
| Context item | One piece of knowledge, skill or artifact, with its embedding |
| Governed metric | A metric defined once in a semantic view (`NET_REVENUE`) that every agent must use |
| Agent profile | An agent that consumes the pack: its own model and persona (`AGENT_PROFILE`) |
| Revocation | A record that an item may no longer be used (`CONTEXT_REVOCATION`) |
| Grounded answer | An agent's reply plus the item ids it cited and the governed metric value it used |

## Model
- Aggregate: **ContextPack** (root) -> ContextItem* ; invariant: a revoked item is never returned to any agent.
- Entity: AgentProfile. Value objects: Citation (item_id), MetricReading (metric, value).
- Domain events: `ContextItemRevoked`, `ContextItemRestored`, `AgentAnswered` (row in `AGENT_ANSWER`).

## Mapping to Snowflake (schema COCO_DEMOS.PORTABLE_AGENT_CONTEXT)
| Domain | Object |
|---|---|
| ContextItem | table `CONTEXT_ITEM` (+ `VECTOR` embedding via AI_EMBED) |
| Revocation | table `CONTEXT_REVOCATION` + row access policy `CONTEXT_ACCESS` on `CONTEXT_ITEM` |
| Governed metric | semantic view `REVENUE_METRICS` over table `SALES_ORDER` |
| AgentProfile | table `AGENT_PROFILE` |
| AgentAnswered | procedure `ASK_AGENT` writes table `AGENT_ANSWER` |
| Eval | table `EVAL_QUESTION`, procedure `RUN_EVAL`, view `PORTABILITY_SCORECARD` |
