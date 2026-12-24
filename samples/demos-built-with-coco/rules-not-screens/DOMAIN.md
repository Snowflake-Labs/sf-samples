# Domain: Rules, not screens

**Bounded context:** Revenue questions at a fictional retailer, Lumen Outfitters. An AI analyst answers numeric business questions by writing SQL. The context measures whether it applies the company's business rules or only copies what the raw table looks like.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Order | One customer purchase row (`ORDERS`). |
| Net revenue | gross_amount - discount_amount, only for COMPLETE orders, never test accounts. |
| Counted order | A COMPLETE or REFUNDED order from a real (non-test) account. |
| Active customer | A real customer with a COMPLETE order in the 90 days before the as-of date (2026-12-01). |
| Region | The **billing** region, never the shipping region. |
| Refund rate | REFUNDED / counted orders. |
| Business question | A plain-English question with one numeric answer (`BUSINESS_QUESTIONS`). |
| Answer key | The correct number for a question, computed by hand-written SQL (`ANSWER_KEY`). |
| Arm | What the AI analyst is given: `RAW_TABLE` (column names only) or `SEMANTIC_VIEW` (the governed definitions). |
| Attempt | One generated SQL + its result + PASS/FAIL against the answer key (`ATTEMPTS`). |

## Entities, value objects, aggregates
- Entity: Order (order_id). Entity: BusinessQuestion (question_id).
- Value objects: Arm, Verdict (PASS / WRONG / ERROR).
- Aggregate: EvalRun (run_id) owns its Attempts.

## Domain events
- `QuestionAsked` -> `SqlGenerated` -> `SqlExecuted` -> `AttemptGraded`.

## Mapping to Snowflake
| Domain | Object |
|---|---|
| Orders | `COCO_DEMOS.RULES_NOT_SCREENS.ORDERS` |
| Business rules | semantic view `REVENUE_RULES` |
| Questions / answer key | `BUSINESS_QUESTIONS`, view `ANSWER_KEY` |
| Eval run | procedure `RUN_EVAL(arm)`, table `ATTEMPTS` |
| Scoreboard | dynamic table `SCOREBOARD` |
