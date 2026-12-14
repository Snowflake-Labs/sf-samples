# Domain: support ticket triage decisions

**Bounded context:** triaging inbound support tickets. Each ticket is asked a fixed set of yes/no decision questions; a policy turns the answers into exactly one queue.

| Term | Meaning | Snowflake object |
| --- | --- | --- |
| Ticket | One customer message + tier | `TICKETS` |
| Decision question | A yes/no check with a key (refund, legal, security, outage, human, cancel, angry, billing_error) | `DECISION_QUESTIONS` |
| Gold answer | Hand-written correct answer for (ticket, question) | `GOLD_ANSWERS` |
| Decision | A model's answer for (ticket, question) | `SINGLE_DECISIONS`, `BATCHED_DECISIONS` view |
| Batched call | One AI_COMPLETE call answering all 8 questions for a ticket | `BATCHED_CALLS` |
| Policy rule | If question X is true, send to queue Q; lowest priority wins | `POLICY_RULES` |
| Queue | Where a ticket goes | `ROUTED_TICKETS` dynamic table |
| Run | One timed execution of a path | `RUN_LOG` |
| Scoreboard | Correct / missed / false alarms per path | `DECISION_SCOREBOARD` view |

- Entities: Ticket, Policy rule. Value objects: Decision question, Decision, Queue.
- Aggregate: Ticket triage (ticket + 8 decisions + one queue). Invariant: exactly one queue per ticket.
- Domain events: TicketsDecided, PolicyChanged, TicketsRerouted.

Key separation: decisions are model output stored as data; routing policy is deterministic SQL that never calls a model.
