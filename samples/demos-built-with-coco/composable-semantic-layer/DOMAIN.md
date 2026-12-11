# Domain model: composable semantic layer

## Bounded context
**Revenue reporting.** Several teams (finance, sales) answer questions about the same orders. The context owns one
thing: what "net revenue" means, and making every team's semantic view use that one meaning.

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Sales order | One customer order with gross amount, discount and status (COMPLETE, REFUNDED, CANCELLED). |
| Revenue rule | Which order statuses count as revenue. Owned by central analytics. |
| Recognized order | A sales order with the revenue rule applied: its recognized amount is gross minus discount, or 0. |
| Net revenue | Sum of recognized amounts. Defined exactly once, in the shared revenue layer. |
| Shared revenue layer | The core semantic view that owns customers, orders and net revenue. |
| Composed view | A domain team's semantic view that IMPORTS the shared layer and adds local tables and metrics. |
| Selective import | Importing only named dimensions/metrics; Snowflake brings the entities and join paths they need. |
| Copy-pasted view | A semantic view that duplicates the definitions instead of importing them; the baseline. |
| Drift | Copy-pasted (or any) view's total minus the shared layer's total for the same question. |
| Base data check | A data metric function result on the shared base table (null customer IDs, duplicate order IDs). |

## Entities, value objects, aggregates
- **Customer** (entity, `CUSTOMER_ID`): region, segment (value objects).
- **Sales order** (entity, `ORDER_ID`): money amounts and status (value objects). Aggregate root for recognized orders.
- **Revenue rule** (entity per status): `COUNTS_AS_REVENUE` flag plus its seed value.
- **Order cost** (entity, finance-owned): cost per order.
- **Semantic view** (aggregate): tables, relationships, facts, dimensions, metrics, and its imports.

## Domain events
- `RevenueRuleChanged(status, counts)`: central analytics changes the rule once; every composed view sees it at its next query.
- `RevenueRuleReset`: rule back to seed values.
- `QuestionAsked(question, view)`: Cortex Analyst turns a question into SQL over one semantic view.

## Mapping to Snowflake objects (schema COCO_DEMOS.COMPOSABLE_SEMANTIC_LAYER)
| Domain term | Object | Type |
| --- | --- | --- |
| Customer | CUSTOMER | table |
| Sales order | SALES_ORDER | table (+ NULL_COUNT, DUPLICATE_COUNT DMFs) |
| Order cost | ORDER_COST | table |
| Revenue rule | REVENUE_RULE | table |
| Recognized order | RECOGNIZED_ORDER | view |
| Shared revenue layer | SV_CORE_REVENUE | semantic view |
| Composed views | SV_FINANCE, SV_SALES | semantic views with IMPORTS |
| Copy-pasted view | SV_SALES_COPIED | semantic view (no imports) |
| QuestionAsked | Cortex Analyst REST API | `/api/v2/cortex/analyst/message` |
| Drift | `driftVsCore()` in `app/lib/domain.ts` | app code |
