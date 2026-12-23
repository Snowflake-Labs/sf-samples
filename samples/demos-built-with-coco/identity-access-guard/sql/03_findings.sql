USE SCHEMA COCO_DEMOS.IDENTITY_ACCESS_GUARD;
-- The grant as one line of text the reviewer reads
CREATE FUNCTION IF NOT EXISTS GRANT_TEXT(STATUS STRING, APP STRING, ENT STRING, PRIV BOOLEAN, DAYS INT, NOTE STRING) RETURNS STRING AS
$$ 'Person status: ' || STATUS || '. App: ' || APP || ' (' || ENT || ', privileged: ' || IFF(PRIV,'yes','no') || '). Days since last use: ' || DAYS || '. Reviewer note: ' || NOTE $$;
-- AI reviewer: one AI_CLASSIFY call per grant
CREATE FUNCTION IF NOT EXISTS REVIEWER_LABEL(T STRING) RETURNS STRING AS
$$ AI_CLASSIFY(T, [
  {'label':'KEEP','description':'active person who still uses this access for their current job'},
  {'label':'REVOKE','description':'person left, contract ended, or access unused for months and not needed'},
  {'label':'ESCALATE','description':'suspicious activity, shared login, role change, or privileged admin access that needs a human'}],
  {'task_description':'Access review: decide what to do with one employee app entitlement.'}):labels[0]::STRING $$;
CREATE TABLE IF NOT EXISTS ACCESS_FINDINGS AS
SELECT GRANT_ID, GRANT_TEXT(PERSON_STATUS, APP, ENTITLEMENT, PRIVILEGED, DAYS_SINCE_USED, REVIEWER_NOTE) AS GRANT_TEXT,
       REVIEWER_LABEL(GRANT_TEXT(PERSON_STATUS, APP, ENTITLEMENT, PRIVILEGED, DAYS_SINCE_USED, REVIEWER_NOTE)) AS PROPOSED_ACTION
FROM GRANTS_SEED;
