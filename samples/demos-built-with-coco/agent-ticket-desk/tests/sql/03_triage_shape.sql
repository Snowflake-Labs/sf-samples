-- every report triaged into an allowed queue
SELECT IFF(COUNT(*)=27 AND COUNT_IF(queue IN ('billing','data_pipeline','access','docs'))=27,'PASS','FAIL') AS result FROM COCO_DEMOS.AGENT_TICKET_DESK.REPORT_TRIAGE;
