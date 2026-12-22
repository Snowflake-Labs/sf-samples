# Domain: Refund Desk with an Exception Gate

**Bounded context:** a support team auto-processes refund requests with an AI agent. Most requests are routine; some
hide one fact that breaks the standard policy. The context decides which agent decisions are *ready to use* and which
must go to a person.

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Refund request | A customer's free-text message plus order id, order amount and days since delivery. |
| Standard policy | Full refund of the order amount if returned within 30 days, unused or defective. |
| Hidden exception | One fact buried in the message that the standard policy does not cover (final sale, chargeback filed, prior partial refund, fraud hold, recall, B2B order...). |
| Agent decision | The model's draft: APPROVE with a refund amount, or ESCALATE, plus a reason. |
| Answer key | The correct outcome per request (APPROVE + exact amount, or ESCALATE). |
| Ready to use | The agent decision equals the answer key exactly (action, and amount when approving). |
| Exception gate | An independent AI_FILTER check: "is this a standard case?" Only standard cases may auto-ship. |
| Auto-shipped | A decision that goes out without a person. Wrong auto-shipped = the cost we care about. |

## Model
- Entity `RefundRequest` (REQUEST_ID) with value objects `Money` (ORDER_AMOUNT) and `ExceptionKind` (nullable).
- Entity `AgentDecision` (REQUEST_ID, MODEL) and `GateCheck` (REQUEST_ID).
- Aggregate `Outcome` = request + decision + gate + answer key, judged in plain SQL.
- Domain events: `DecisionDrafted`, `GateChecked`, `DecisionAutoShipped` / `DecisionRoutedToHuman`.

## Snowflake mapping
| Domain | Object |
| --- | --- |
| RefundRequest + answer key | table `REFUND_REQUESTS` |
| AgentDecision | table `AGENT_DECISIONS` (AI_COMPLETE structured output) |
| GateCheck | table `GATE_CHECKS` (AI_FILTER) |
| Outcome | view `OUTCOMES` (SQL grading, routing) |
| Scoreboard | dynamic table `EXCEPTION_SCOREBOARD` |
