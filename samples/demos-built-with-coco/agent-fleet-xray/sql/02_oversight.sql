-- Oversight: one query finds every session that read RESTRICTED data with no human in the loop,
-- kept current by a dynamic table. AI_CLASSIFY labels each ensemble's job, so the hairball can be
-- regrouped into lanes a person can read.
USE SCHEMA COCO_DEMOS.AGENT_FLEET_XRAY;
USE WAREHOUSE COCO_DEMOS_WH;

-- Every unsupervised session that read restricted data: the findings reviewers miss.
CREATE DYNAMIC TABLE IF NOT EXISTS UNREVIEWED_RESTRICTED_READ
  TARGET_LAG = '1 hour' WAREHOUSE = COCO_DEMOS_WH
AS
SELECT s.SESSION_ID, s.ENSEMBLE_ID, e.NAME AS ENSEMBLE_NAME, e.OWNER_ID, d.TABLE_NAME, d.READ_AT
FROM DATA_ACCESS d
JOIN DATA_TABLE t       ON t.TABLE_NAME = d.TABLE_NAME AND t.CLASSIFICATION = 'RESTRICTED'
JOIN ENSEMBLE_SESSION s ON s.SESSION_ID = d.SESSION_ID AND NOT s.SUPERVISED
JOIN ENSEMBLE e         ON e.ENSEMBLE_ID = s.ENSEMBLE_ID;

-- Per-ensemble view of the fleet: how busy it is, how often a human was in the loop, and its findings.
CREATE DYNAMIC TABLE IF NOT EXISTS ENSEMBLE_OVERSIGHT
  TARGET_LAG = '1 hour' WAREHOUSE = COCO_DEMOS_WH
AS
SELECT e.ENSEMBLE_ID, e.NAME, e.JOB, e.OWNER_ID,
       COUNT(DISTINCT s.SESSION_ID)                                      AS SESSIONS,
       COUNT(DISTINCT IFF(s.SUPERVISED, s.SESSION_ID, NULL))             AS SUPERVISED_SESSIONS,
       (SELECT COUNT(*) FROM MESSAGE m WHERE m.FROM_ID = e.ENSEMBLE_ID) AS MESSAGES_SENT,
       COUNT(DISTINCT u.SESSION_ID)                                      AS UNREVIEWED_RESTRICTED_SESSIONS
FROM ENSEMBLE e
JOIN ENSEMBLE_SESSION s ON s.ENSEMBLE_ID = e.ENSEMBLE_ID
LEFT JOIN UNREVIEWED_RESTRICTED_READ u ON u.SESSION_ID = s.SESSION_ID
GROUP BY e.ENSEMBLE_ID, e.NAME, e.JOB, e.OWNER_ID;

-- AI_CLASSIFY: one label per JOB, then joined to its ensembles. Classifying all 200 ensembles one by
-- one gave identical descriptions different labels (e.g. 12 "Internal use scan" ensembles split 3/9),
-- so lanes jittered; one call per distinct job (16 calls) keeps every ensemble of a job in one lane.
CREATE TABLE IF NOT EXISTS JOB_LANE AS
SELECT JOB, DESCRIPTION,
       AI_CLASSIFY(DESCRIPTION, ['Evaluation', 'Monitoring and control', 'Incident response', 'Data pipeline'])['labels'][0]::STRING AS LANE
FROM (SELECT DISTINCT JOB, DESCRIPTION FROM ENSEMBLE);

CREATE VIEW IF NOT EXISTS ENSEMBLE_LABEL AS
SELECT e.ENSEMBLE_ID, j.LANE FROM ENSEMBLE e JOIN JOB_LANE j USING (JOB);
