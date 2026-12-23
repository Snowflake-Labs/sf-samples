// Every query the app runs, kept here so the "Why this number?" drawer shows exactly what ran.
const S = 'COCO_DEMOS.AGENT_FLEET_XRAY';

export const FLEET_SQL = `SELECT o.ENSEMBLE_ID, o.NAME, o.JOB, o.OWNER_ID, l.LANE,
       o.SESSIONS, o.SUPERVISED_SESSIONS, o.MESSAGES_SENT, o.UNREVIEWED_RESTRICTED_SESSIONS
FROM ${S}.ENSEMBLE_OVERSIGHT o
JOIN ${S}.ENSEMBLE_LABEL l USING (ENSEMBLE_ID)
ORDER BY o.ENSEMBLE_ID`;

export const RESEARCHERS_SQL = `SELECT RESEARCHER_ID, NAME, FOCUS FROM ${S}.RESEARCHER ORDER BY RESEARCHER_ID`;

// The grey lines: the busiest ensemble-to-ensemble links (all 200 ensembles stay on screen).
export const AGENT_EDGES_SQL = `SELECT FROM_ID, TO_ID, COUNT(*) AS N
FROM ${S}.MESSAGE
WHERE KIND = 'agent' AND FROM_ID <> TO_ID
GROUP BY 1, 2
ORDER BY N DESC
LIMIT 900`;

// The green lines: a researcher messaging an ensemble during a session.
export const HUMAN_EDGES_SQL = `SELECT FROM_ID, TO_ID, COUNT(*) AS N
FROM ${S}.MESSAGE
WHERE KIND = 'human'
GROUP BY 1, 2`;

export const TOTALS_SQL = `SELECT (SELECT COUNT(*) FROM ${S}.MESSAGE)                    AS MESSAGES,
       (SELECT COUNT(*) FROM ${S}.ENSEMBLE_SESSION)                       AS SESSIONS,
       (SELECT COUNT_IF(NOT SUPERVISED) FROM ${S}.ENSEMBLE_SESSION)       AS UNSUPERVISED_SESSIONS,
       (SELECT COUNT(*) FROM ${S}.DATA_ACCESS)                            AS DATA_READS`;

// The finding: every unsupervised session that read RESTRICTED data. One dynamic table keeps it current.
export const FINDINGS_SQL = `SELECT SESSION_ID, ENSEMBLE_ID, ENSEMBLE_NAME, OWNER_ID, TABLE_NAME, READ_AT
FROM ${S}.UNREVIEWED_RESTRICTED_READ
ORDER BY READ_AT`;

// What a human spot check finds: reviewers read a fixed 10% sample of session transcripts.
export const SPOT_CHECK_SQL = `SELECT COUNT(DISTINCT u.SESSION_ID) AS FOUND_BY_SPOT_CHECK,
       (SELECT COUNT(DISTINCT SESSION_ID) FROM ${S}.UNREVIEWED_RESTRICTED_READ) AS TOTAL_FINDINGS,
       (SELECT COUNT(*) FROM ${S}.ENSEMBLE_SESSION WHERE ABS(HASH(SESSION_ID)) % 10 = 0) AS SESSIONS_READ
FROM ${S}.UNREVIEWED_RESTRICTED_READ u
WHERE ABS(HASH(u.SESSION_ID)) % 10 = 0`;

export const LANES = ['Evaluation', 'Monitoring and control', 'Incident response', 'Data pipeline'] as const;

export const CLASSIFY_SQL = `SELECT AI_CLASSIFY(?, ['Evaluation', 'Monitoring and control', 'Incident response', 'Data pipeline'])['labels'][0]::STRING AS LANE`;
