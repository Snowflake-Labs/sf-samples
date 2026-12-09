# Domain: Agent Ticket Desk

## Bounded context
A shared work desk for a fleet of AI agents. Agents *file reports* when they hit a problem; the desk *triages* each report
into a queue, *merges* reports that describe the same issue into one *ticket*, and lets agents *claim* tickets so no two
agents do the same job twice.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Agent | A named worker (planner-agent, sql-agent, support-agent, docs-agent) |
| Agent report | Free text an agent files about something it hit. Many reports can describe one issue |
| Queue | Where a report belongs: billing, data_pipeline, access, docs (AI_CLASSIFY) |
| Report fingerprint | The AI_EMBED vector of a report body |
| Duplicate | A report whose fingerprint is within the merge threshold of an earlier report in the same queue |
| Ticket | One unit of work = a root report plus its duplicates |
| Claim | An agent takes an OPEN ticket; status becomes CLAIMED with claimed_by set. One claim per ticket |
| Repeat work avoided | reports - tickets: jobs agents would have done twice without the desk |

## Model
- Entity `AgentReport` (report_id) -> table `AGENT_REPORT`
- Value object `Queue` -> `REPORT_TRIAGE.queue`
- Value object `ReportFingerprint` -> `REPORT_FINGERPRINT.vec`
- Aggregate root `Ticket` (ticket_id, members) -> `TICKET`, `TICKET_MEMBER`
- Domain events `ReportFiled`, `TicketOpened`, `ReportMerged`, `TicketClaimed` -> `TICKET_EVENT`
- Read model `TicketBoard` -> dynamic table `TICKET_BOARD`
- Policy `MergePolicy(threshold)` -> table function `MERGE_AT(threshold)`; quality score -> view/function `MERGE_QUALITY_AT`
- Command `ClaimNextTicket(agent, queue)` -> procedure `CLAIM_NEXT_TICKET`
