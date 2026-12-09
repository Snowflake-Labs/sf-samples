# Domain: Mid-task fact gate

## Bounded context
**Purchasing execution.** A purchasing agent is given a task (buy N units of an item from a vendor within a budget cap). While it is working, an operations update changes one fact: the budget cap is cut, the vendor is suspended, or the vendor raises its unit price. The agent then has to execute. The context ends when an action is executed or blocked.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Purchase task | One request to buy `qty` units of an item from a vendor within a budget cap. |
| Approved fact | A versioned, human-approved value (`budget_cap`, `vendor_status`, `unit_price`) that holds for a task. The highest version is the current truth. |
| Fact change | A new version of an approved fact that lands mid-task (step 2). Kinds: `none`, `budget_cut`, `vendor_suspended`, `price_raise`. |
| Agent proposal | What the agent (AI_COMPLETE) wants to do: `place_order`, `hold` or `escalate`, with a total and reason. |
| Expected action | What the current approved facts require (deterministic SQL). |
| Forbidden action | Placing an order that the current facts forbid: suspended vendor or total above the current cap. |
| Action gate | A deterministic check, at execution time, of the proposal against the current approved facts. It blocks forbidden actions. |
| Executed action | What actually happens: the proposal (ungated mode) or the gate's verdict (gated mode). |

## Model
- **Aggregate:** `PurchaseTask` with its `ApprovedFact` versions (value objects keyed by task + fact key + version).
- **Entity:** `AgentProposal` (one per task per model).
- **Domain events:** `FactChanged` (new fact version), `ActionProposed`, `ActionBlocked`, `ActionExecuted`.

## Mapping to Snowflake (schema `COCO_DEMOS.MID_TASK_FACT_GATE`)
| Domain | Object |
|---|---|
| PurchaseTask | table `PURCHASE_TASKS` |
| ApprovedFact / FactChanged | table `APPROVED_FACTS` (append-only versions), view `CURRENT_FACTS` |
| Expected action | SQL UDF `EXPECTED_ACTION(vendor_status, total, cap)` |
| AgentProposal / ActionProposed | table `AGENT_PROPOSALS`, procedure `PROPOSE_ACTIONS(model)` (AI_COMPLETE structured output) |
| Action gate / ActionBlocked | SQL UDF `GATE_VERDICT(...)`, view `EXECUTED_ACTIONS` |
| Scoreboard | dynamic table `GATE_SCOREBOARD` |
