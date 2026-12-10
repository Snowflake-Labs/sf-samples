# Finance data incident runbook
- P1 = exec dashboard wrong. Post a status update within 15 min, then every 30 min.
- Incident responder scope: triage, impact sizing, stakeholder comms. Finance data in Snowflake (COCO_DEMOS.MIDNIGHT_PAGER) is read-only for responders.
- Code and data fixes belong to the finance data team, who work in Snowflake with CoCo.
  Open a DATA_TEAM_HANDOFFS record with root cause, evidence SQL and the requested fix; they implement, test and backfill.
- Postmortems: blameless. Timeline in UTC, root cause, contributing factors, impact ($ and rows), action items with owners.
