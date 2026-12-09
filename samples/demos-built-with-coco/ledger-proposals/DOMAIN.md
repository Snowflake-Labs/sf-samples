# Domain: AI-proposed ledger changes (bounded context: Bookkeeping Review)

An AI bookkeeper **proposes** general-ledger (GL) changes; the ledger owner **approves or rejects**; only approved proposals become **posted entries**. The ledger keeps the record and the audit trail, not the model.

## Ubiquitous language
- **Bank line** (`BANK_LINE`): a raw bank-feed transaction (memo, amount, date). Input.
- **GL account** (`GL_ACCOUNT`): an account in the chart of accounts (label + short description).
- **Proposal** (`GL_PROPOSAL`): the AI's suggested account for a bank line. Status PROPOSED -> APPROVED | REJECTED. Never posts by itself.
- **Reviewer decision** (`REVIEW_PROPOSAL` procedure): the owner's approve/reject, with an optional override account.
- **Posted entry** (`GL_ENTRY`): append-only ledger row; exists only via an approved decision.
- **Audit event** (`AUDIT_EVENT`): who did what, when (PROPOSED, APPROVED, REJECTED, OVERRIDDEN).
- **Trial balance** (`TRIAL_BALANCE` dynamic table): totals per account from posted entries only.

## Aggregates / entities
- Proposal aggregate = proposal + its audit events; invariant: a posted entry requires an APPROVED proposal.
- Value objects: Money (NUMBER(12,2)), AccountLabel.

## Domain events
ProposalCreated, ProposalApproved, ProposalRejected, ProposalOverridden -> rows in AUDIT_EVENT.

## Snowflake mapping
| Domain | Object |
|---|---|
| Bank line | table BANK_LINE |
| GL account | table GL_ACCOUNT |
| Proposal | table GL_PROPOSAL (filled by AI_CLASSIFY) |
| Reviewer decision | procedure REVIEW_PROPOSAL |
| Posted entry | table GL_ENTRY |
| Audit event | table AUDIT_EVENT |
| Trial balance | dynamic table TRIAL_BALANCE |
| Approval invariant | view V_UNAPPROVED_POSTINGS (must be empty) |
