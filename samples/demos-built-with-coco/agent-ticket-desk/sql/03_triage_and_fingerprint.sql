USE WAREHOUSE COCO_DEMOS_WH;
-- 27 AI_CLASSIFY calls: one set-based INSERT...SELECT
INSERT INTO COCO_DEMOS.AGENT_TICKET_DESK.REPORT_TRIAGE (report_id, queue)
SELECT report_id,
  AI_CLASSIFY(body, [
    {'label':'billing','description':'invoices, refunds, tax, prices, payments'},
    {'label':'data_pipeline','description':'data loads, tables, duplicates, timestamps, pipelines'},
    {'label':'access','description':'roles, privileges, credentials, tokens, masking of sensitive columns'},
    {'label':'docs','description':'documentation, guides, runbooks, outdated pages'}])['labels'][0]::STRING
FROM COCO_DEMOS.AGENT_TICKET_DESK.AGENT_REPORT
WHERE report_id NOT IN (SELECT report_id FROM COCO_DEMOS.AGENT_TICKET_DESK.REPORT_TRIAGE);
-- 27 AI_EMBED calls: the report fingerprint
INSERT INTO COCO_DEMOS.AGENT_TICKET_DESK.REPORT_FINGERPRINT (report_id, vec)
SELECT report_id, AI_EMBED('snowflake-arctic-embed-l-v2.0', body)
FROM COCO_DEMOS.AGENT_TICKET_DESK.AGENT_REPORT
WHERE report_id NOT IN (SELECT report_id FROM COCO_DEMOS.AGENT_TICKET_DESK.REPORT_FINGERPRINT);
