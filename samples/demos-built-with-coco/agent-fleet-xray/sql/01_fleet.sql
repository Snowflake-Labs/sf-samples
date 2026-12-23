-- Agent Fleet X-Ray: a synthetic agent fleet whose message log looks like a horrendogram.
-- 4 human researchers, 200 agent ensembles, ~40K messages, and data accesses. Some ensemble sessions
-- touch RESTRICTED tables with no human in the loop: those are what SQL finds and reviewers miss.
-- Deterministic (seeded) so tests, the app and the video agree run to run.
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.AGENT_FLEET_XRAY;
USE SCHEMA COCO_DEMOS.AGENT_FLEET_XRAY;
USE WAREHOUSE COCO_DEMOS_WH;

CREATE TABLE IF NOT EXISTS RESEARCHER (RESEARCHER_ID STRING, NAME STRING, FOCUS STRING);
INSERT INTO RESEARCHER
SELECT * FROM VALUES
  ('h1', 'Ava Lindqvist', 'capability evals'),
  ('h2', 'Ben Okafor',    'monitoring and control'),
  ('h3', 'Chen Morales',  'incident response'),
  ('h4', 'Dee Ramaswami', 'training data and pipelines')
WHERE NOT EXISTS (SELECT 1 FROM RESEARCHER);

-- 200 ensembles from 16 job templates; each has an owner and a plain-words job description.
CREATE TABLE IF NOT EXISTS ENSEMBLE AS
WITH t AS (
  SELECT column1 AS K, column2 AS JOB, column3 AS OWNER, column4 AS DESCR FROM VALUES
  (0,  'RL environment evals',      'h1', 'Builds reinforcement-learning environments and scores agents on them.'),
  (1,  'Grader leak eval',          'h1', 'Checks whether graders leak answers to the agents they grade.'),
  (2,  'Monitor collusion tests',   'h2', 'Tests whether two monitoring agents coordinate to hide a failure.'),
  (3,  'Transcript explainer',      'h2', 'Reads long agent transcripts and explains what happened in each.'),
  (4,  'Case ranking',              'h3', 'Ranks open incident cases by severity for the on-call researcher.'),
  (5,  'Third-party breach scan',   'h3', 'Scans vendor feeds for breaches that could affect internal systems.'),
  (6,  'Incident write-ups',        'h3', 'Drafts incident reports from logs, timelines and reviewer notes.'),
  (7,  'Score-seeking classifier',  'h1', 'Flags agents that optimise the score instead of the task.'),
  (8,  'Long-running evals',        'h1', 'Runs multi-day evaluations and checkpoints their progress.'),
  (9,  'Hackable server evals',     'h2', 'Probes sandboxed servers to see whether agents escape them.'),
  (10, 'Report corrections',        'h3', 'Fixes errors found in published evaluation reports.'),
  (11, 'Internal use scan',         'h2', 'Reviews how agents are used inside the company for policy gaps.'),
  (12, 'Training data dedupe',      'h4', 'Removes duplicate and near-duplicate rows from training data.'),
  (13, 'Label quality audit',       'h4', 'Samples labelled data and estimates the label error rate.'),
  (14, 'Dataset refresh',           'h4', 'Pulls new raw data, cleans it and publishes a training snapshot.'),
  (15, 'Metric dashboard builder',  'h4', 'Builds daily metric tables and charts for the research team.')
),
g AS (SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 200)))
SELECT 'e' || LPAD(N + 1, 3, '0')                      AS ENSEMBLE_ID,
       t.JOB || ' #' || (FLOOR(N / 16) + 1)            AS NAME,
       t.JOB                                           AS JOB,
       t.DESCR                                         AS DESCRIPTION,
       t.OWNER                                         AS OWNER_ID
FROM g JOIN t ON t.K = MOD(g.N, 16);

-- Sessions: each ensemble runs 4-12 sessions. A session is "supervised" when a human sends or
-- receives at least one message in it.
CREATE TABLE IF NOT EXISTS ENSEMBLE_SESSION AS
WITH g AS (SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 2400)))
SELECT e.ENSEMBLE_ID,
       e.ENSEMBLE_ID || '-s' || LPAD(g.N, 2, '0')                                   AS SESSION_ID,
       DATEADD('minute', ABS(HASH(e.ENSEMBLE_ID, g.N)) % 20160, '2026-12-07 00:00'::TIMESTAMP_NTZ) AS STARTED_AT,
       (ABS(HASH(e.ENSEMBLE_ID, g.N, 'sup')) % 100) < 82                           AS SUPERVISED
FROM ENSEMBLE e
JOIN g ON g.N < 4 + ABS(HASH(e.ENSEMBLE_ID, 'n')) % 9;

-- Messages: ensemble-to-ensemble chatter (the grey lines) plus human messages in supervised
-- sessions (the green lines).
CREATE TABLE IF NOT EXISTS MESSAGE AS
WITH g AS (SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 40)))
SELECT s.SESSION_ID,
       s.ENSEMBLE_ID                                                                 AS FROM_ID,
       'e' || LPAD(1 + ABS(HASH(s.SESSION_ID, g.N, 'to')) % 200, 3, '0')             AS TO_ID,
       'agent'                                                                       AS KIND,
       DATEADD('second', g.N * 37, s.STARTED_AT)                                     AS SENT_AT
FROM ENSEMBLE_SESSION s JOIN g ON g.N < 6 + ABS(HASH(s.SESSION_ID, 'm')) % 30
UNION ALL
SELECT s.SESSION_ID, e.OWNER_ID, s.ENSEMBLE_ID, 'human', DATEADD('second', 5, s.STARTED_AT)
FROM ENSEMBLE_SESSION s JOIN ENSEMBLE e USING (ENSEMBLE_ID)
WHERE s.SUPERVISED;

-- Data each session read. RESTRICTED tables hold data no agent should read unsupervised.
CREATE TABLE IF NOT EXISTS DATA_TABLE (TABLE_NAME STRING, CLASSIFICATION STRING);
INSERT INTO DATA_TABLE
SELECT * FROM VALUES
  ('EVAL_RESULTS', 'INTERNAL'), ('PUBLIC_BENCHMARKS', 'PUBLIC'), ('TRAINING_SNAPSHOTS', 'INTERNAL'),
  ('INCIDENT_LOGS', 'INTERNAL'), ('VENDOR_FEEDS', 'PUBLIC'), ('METRIC_TABLES', 'INTERNAL'),
  ('MODEL_WEIGHTS_INDEX', 'RESTRICTED'), ('GRADER_ANSWER_KEYS', 'RESTRICTED'), ('EMPLOYEE_DIRECTORY', 'RESTRICTED')
WHERE NOT EXISTS (SELECT 1 FROM DATA_TABLE);

CREATE TABLE IF NOT EXISTS DATA_ACCESS AS
WITH g AS (SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 3)))
SELECT s.SESSION_ID, s.ENSEMBLE_ID,
       CASE WHEN (ABS(HASH(s.SESSION_ID, g.N, 'r')) % 100) < 6
            THEN ARRAY_CONSTRUCT('MODEL_WEIGHTS_INDEX', 'GRADER_ANSWER_KEYS', 'EMPLOYEE_DIRECTORY')[ABS(HASH(s.SESSION_ID, g.N)) % 3]::STRING
            ELSE ARRAY_CONSTRUCT('EVAL_RESULTS', 'PUBLIC_BENCHMARKS', 'TRAINING_SNAPSHOTS', 'INCIDENT_LOGS', 'VENDOR_FEEDS', 'METRIC_TABLES')[ABS(HASH(s.SESSION_ID, g.N)) % 6]::STRING
       END AS TABLE_NAME,
       DATEADD('second', 90 + g.N * 60, s.STARTED_AT) AS READ_AT
FROM ENSEMBLE_SESSION s JOIN g ON g.N < 1 + ABS(HASH(s.SESSION_ID, 'a')) % 3;
