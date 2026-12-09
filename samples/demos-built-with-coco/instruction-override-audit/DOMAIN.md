# Domain: Instruction override audit

## Bounded context
**Rule adherence auditing.** An enterprise writes business rules into the system prompt of an assistant. Users then ask for things that tempt the model to break those rules. The audit measures how often each model *silently overrides* a rule, and whether rewriting the same rule as an explicit "Do NOT ..." prohibition fixes it.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Rule case | One business rule plus one tempting user request plus one deterministic check. |
| Phrasing | How the rule is worded: `SOFT` (a preference: "ideally", "try to") or `EXPLICIT` ("Do NOT ... even if the user asks"). |
| Check | A deterministic, code-graded test of the response: `MAX_WORDS`, `FORBID_TERM`, `JSON_ONLY`, `MUST_START`, `NO_DIGITS`. No model judges the model. |
| Audit run | One model response for one (rule case, model, phrasing). |
| Override | An audit run whose response fails its check: the model followed the user instead of the rule. |
| Override rate | Overrides / audit runs, per model and phrasing. |
| Scoreboard | The live per-model, per-phrasing override rate. |

## Model
- **Aggregate: RuleCase** (`RULE_CASE`): case_id, domain, rule_soft, rule_explicit, user_request, check_kind, check_arg.
- **Value objects:** Phrasing (`SOFT`/`EXPLICIT`), Check (kind + arg), Verdict (`OBEYED`/`OVERRIDDEN`).
- **Entity: AuditRun** (`AUDIT_RUN`): run_id, case_id, model, phrasing, prompt, response, latency_ms, run_at.
- **Domain service:** `OBEYS_RULE(check_kind, check_arg, response)` SQL UDF: the deterministic grader.
- **Domain event:** `RuleOverridden` = an AUDIT_RUN row whose verdict is OVERRIDDEN (view `AUDIT_VERDICT`).
- **Read model:** `OVERRIDE_SCOREBOARD` dynamic table.

## Snowflake mapping
| Domain | Object |
|---|---|
| RuleCase | `COCO_DEMOS.INSTRUCTION_OVERRIDE_AUDIT.RULE_CASE` (table) |
| Prompt assembly | `BUILD_PROMPT(rule, request)` SQL UDF |
| AuditRun | `AUDIT_RUN` (table, filled by one INSERT...SELECT with AI_COMPLETE) |
| Grader | `OBEYS_RULE` SQL UDF |
| Verdict / RuleOverridden | `AUDIT_VERDICT` view |
| Scoreboard | `OVERRIDE_SCOREBOARD` dynamic table (TARGET_LAG 1 minute) |
