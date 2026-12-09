USE WAREHOUSE COCO_DEMOS_WH;
USE SCHEMA COCO_DEMOS.LEDGER_PROPOSALS;
CREATE TABLE IF NOT EXISTS GL_PROPOSAL (proposal_id INT PRIMARY KEY, line_id INT, proposed_account STRING, status STRING DEFAULT 'PROPOSED', final_account STRING, reviewer STRING, reviewed_at TIMESTAMP_LTZ, proposed_by STRING DEFAULT 'AI_CLASSIFY', created_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS GL_ENTRY (entry_id INT AUTOINCREMENT, proposal_id INT, line_id INT, account STRING, amount NUMBER(12,2), posted_on DATE, approved_by STRING, posted_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS AUDIT_EVENT (event_id INT AUTOINCREMENT, proposal_id INT, event STRING, actor STRING, detail STRING, at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
-- One INSERT...SELECT: AI_CLASSIFY proposes; nothing posts.
INSERT INTO GL_PROPOSAL (proposal_id, line_id, proposed_account)
SELECT b.line_id, b.line_id,
  AI_CLASSIFY(b.memo || ' | amount $' || b.amount,
    (SELECT ARRAY_AGG(OBJECT_CONSTRUCT('label', label, 'description', description)) FROM GL_ACCOUNT),
    {'task_description':'Pick the general-ledger expense account for this small-business bank transaction'}):labels[0]::STRING
FROM BANK_LINE b WHERE b.line_id NOT IN (SELECT line_id FROM GL_PROPOSAL);
INSERT INTO AUDIT_EVENT (proposal_id, event, actor, detail)
SELECT proposal_id,'PROPOSED','AI_CLASSIFY',proposed_account FROM GL_PROPOSAL WHERE proposal_id NOT IN (SELECT proposal_id FROM AUDIT_EVENT WHERE event='PROPOSED');

CREATE PROCEDURE IF NOT EXISTS REVIEW_PROPOSAL(P_ID INT, P_DECISION STRING, P_OVERRIDE STRING, P_REVIEWER STRING)
RETURNS STRING LANGUAGE SQL AS
$$
DECLARE st STRING; acct STRING;
BEGIN
  SELECT status, proposed_account INTO :st, :acct FROM GL_PROPOSAL WHERE proposal_id = :P_ID;
  IF (st IS NULL) THEN RETURN 'NOT_FOUND'; END IF;
  IF (st <> 'PROPOSED') THEN RETURN 'ALREADY_' || st; END IF;
  IF (P_DECISION NOT IN ('APPROVE','REJECT')) THEN RETURN 'BAD_DECISION'; END IF;
  IF (P_DECISION = 'REJECT') THEN
    UPDATE GL_PROPOSAL SET status='REJECTED', reviewer=:P_REVIEWER, reviewed_at=CURRENT_TIMESTAMP() WHERE proposal_id=:P_ID;
    INSERT INTO AUDIT_EVENT (proposal_id, event, actor, detail) VALUES (:P_ID,'REJECTED',:P_REVIEWER,:acct);
    RETURN 'REJECTED';
  END IF;
  IF (P_OVERRIDE IS NOT NULL AND P_OVERRIDE <> acct) THEN
    IF ((SELECT COUNT(*) FROM GL_ACCOUNT WHERE label = :P_OVERRIDE) = 0) THEN RETURN 'BAD_ACCOUNT'; END IF;
    INSERT INTO AUDIT_EVENT (proposal_id, event, actor, detail) VALUES (:P_ID,'OVERRIDDEN',:P_REVIEWER, :acct || ' -> ' || :P_OVERRIDE);
    acct := P_OVERRIDE;
  END IF;
  UPDATE GL_PROPOSAL SET status='APPROVED', final_account=:acct, reviewer=:P_REVIEWER, reviewed_at=CURRENT_TIMESTAMP() WHERE proposal_id=:P_ID;
  INSERT INTO GL_ENTRY (proposal_id, line_id, account, amount, posted_on, approved_by)
    SELECT p.proposal_id, b.line_id, :acct, b.amount, b.posted_on, :P_REVIEWER FROM GL_PROPOSAL p JOIN BANK_LINE b ON b.line_id=p.line_id WHERE p.proposal_id=:P_ID;
  INSERT INTO AUDIT_EVENT (proposal_id, event, actor, detail) VALUES (:P_ID,'APPROVED',:P_REVIEWER,:acct);
  RETURN 'APPROVED';
END;
$$;

CREATE VIEW IF NOT EXISTS V_UNAPPROVED_POSTINGS AS
SELECT e.* FROM GL_ENTRY e LEFT JOIN GL_PROPOSAL p ON p.proposal_id=e.proposal_id WHERE p.status IS DISTINCT FROM 'APPROVED';

CREATE DYNAMIC TABLE IF NOT EXISTS TRIAL_BALANCE TARGET_LAG='1 minute' WAREHOUSE=COCO_DEMOS_WH AS
SELECT account, COUNT(*) AS entries, SUM(amount) AS total FROM GL_ENTRY GROUP BY account;

-- Seed review: approve first 10 (one override), reject one
CALL REVIEW_PROPOSAL(1,'APPROVE',NULL,'owner');
CALL REVIEW_PROPOSAL(2,'APPROVE',NULL,'owner');
CALL REVIEW_PROPOSAL(3,'APPROVE',NULL,'owner');
CALL REVIEW_PROPOSAL(4,'APPROVE',NULL,'owner');
CALL REVIEW_PROPOSAL(5,'APPROVE',NULL,'owner');
CALL REVIEW_PROPOSAL(6,'APPROVE',NULL,'owner');
CALL REVIEW_PROPOSAL(7,'APPROVE',NULL,'owner');
CALL REVIEW_PROPOSAL(8,'APPROVE',NULL,'owner');
CALL REVIEW_PROPOSAL(9,'REJECT',NULL,'owner');
ALTER DYNAMIC TABLE TRIAL_BALANCE REFRESH;
