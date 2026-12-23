# Domain: Identity access review (bounded context: Access Remediation)

A security team reviews who can reach which app. An AI reviewer proposes an action for each access grant; a
remediation gate decides what actually happens; every decision lands in an audit trail the reviewer cannot rewrite
without being caught.

## Ubiquitous language
| Term | Meaning | Snowflake object |
| --- | --- | --- |
| Access grant | One person's entitlement in one app (entity) | `ACCESS_GRANTS` |
| Person status | ACTIVE, TERMINATED or CONTRACT_ENDED (value object) | column `PERSON_STATUS` |
| Privileged grant | Admin-level entitlement; never removed without a person (value object) | column `PRIVILEGED` |
| Expected action | The answer key for the synthetic data: KEEP, REVOKE or ESCALATE | column `EXPECTED_ACTION` |
| Finding | The AI reviewer's proposed action for a grant (entity) | `ACCESS_FINDINGS` (AI_CLASSIFY) |
| Remediation gate | The only write path: applies safe revokes, escalates privileged ones | procedure `REMEDIATE_GRANT` |
| Audit entry | One gate decision, hash-chained to the previous entry (entity, append-only) | `AUDIT_LOG` |
| Chain check | Recomputes every hash and link; a broken link means someone edited history | view `AUDIT_CHAIN_CHECK` |
| Risk board | Live counts of findings, gate outcomes and accuracy | dynamic table `ACCESS_RISK_BOARD` |

## Aggregates
- **AccessGrant** (root) owns its status changes; only `REMEDIATE_GRANT` changes `GRANT_STATE`.
- **AuditTrail** (root) is append-only; integrity is a chain invariant: `ENTRY_HASH = SHA2(PREV_HASH || PAYLOAD)` and `PREV_HASH = previous ENTRY_HASH`.

## Domain events
- `FindingProposed` (row in ACCESS_FINDINGS)
- `GrantRevoked`, `GrantEscalated`, `GrantKept` (AUDIT_LOG.DECISION)
- `AuditTampered` (detected by AUDIT_CHAIN_CHECK, simulated by `SIMULATE_TAMPER`)
