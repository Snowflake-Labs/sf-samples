-- 02: scan metadata: AI_CLASSIFY names the topic a title gives away, AI_REDACT removes personal details
CREATE TABLE IF NOT EXISTS COCO_DEMOS.METADATA_IS_CONTENT.METADATA_FINDINGS (
  SESSION_ID NUMBER NOT NULL, TOPIC VARCHAR NOT NULL, REDACTED_TITLE VARCHAR NOT NULL,
  HAS_PERSONAL_DETAIL BOOLEAN NOT NULL, SCANNED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP());
INSERT INTO COCO_DEMOS.METADATA_IS_CONTENT.METADATA_FINDINGS (SESSION_ID, TOPIC, REDACTED_TITLE, HAS_PERSONAL_DETAIL)
SELECT SESSION_ID, TOPIC, REDACTED, REDACTED <> CHAT_TITLE
FROM (
  SELECT SESSION_ID, CHAT_TITLE,
    AI_CLASSIFY(CHAT_TITLE, [
      {'label':'health','description':'physical or mental health, medication, pregnancy, addiction, therapy'},
      {'label':'money','description':'debt, loans, credit, taxes, bankruptcy, inheritance, bank transfers'},
      {'label':'legal','description':'courts, lawyers, immigration, restraining orders, workplace complaints'},
      {'label':'family','description':'children, custody, divorce, private family matters'},
      {'label':'none','description':'work, coding, cooking, travel, hobbies, everyday tasks'}])['labels'][0]::VARCHAR AS TOPIC,
    AI_REDACT(CHAT_TITLE)::VARCHAR AS REDACTED
  FROM COCO_DEMOS.METADATA_IS_CONTENT.SESSION_METADATA);
