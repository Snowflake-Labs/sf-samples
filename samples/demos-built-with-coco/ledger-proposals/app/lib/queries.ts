import { SCHEMA } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';

export async function ledgerState() {
  const [p, tb, au, st] = await Promise.all([
    snowflake.query(`SELECT p.proposal_id AS ID, b.posted_on::STRING AS POSTED_ON, b.memo AS MEMO, b.amount::FLOAT AS AMOUNT, p.proposed_account AS PROPOSED, p.final_account AS FINAL, p.status AS STATUS
      FROM ${SCHEMA}.GL_PROPOSAL p JOIN ${SCHEMA}.BANK_LINE b ON b.line_id = p.line_id ORDER BY p.proposal_id`),
    snowflake.query(`SELECT account AS ACCOUNT, entries AS ENTRIES, total::FLOAT AS TOTAL FROM ${SCHEMA}.TRIAL_BALANCE ORDER BY total DESC`),
    snowflake.query(`SELECT proposal_id AS ID, event AS EVENT, actor AS ACTOR, detail AS DETAIL, TO_CHAR(at,'HH24:MI:SS') AS AT FROM ${SCHEMA}.AUDIT_EVENT ORDER BY event_id DESC LIMIT 200`),
    snowflake.query(`SELECT (SELECT COUNT(*) FROM ${SCHEMA}.GL_PROPOSAL) AS PROPOSALS,
       (SELECT COUNT(*) FROM ${SCHEMA}.GL_PROPOSAL WHERE status='PROPOSED') AS PENDING,
       (SELECT COUNT(*) FROM ${SCHEMA}.GL_ENTRY) AS POSTED,
       (SELECT COUNT(*) FROM ${SCHEMA}.V_UNAPPROVED_POSTINGS) AS UNAPPROVED,
       (SELECT COUNT_IF(p.proposed_account = b.expected_account) FROM ${SCHEMA}.GL_PROPOSAL p JOIN ${SCHEMA}.BANK_LINE b USING (line_id)) AS AI_MATCHES`),
  ]);
  return { proposals: p.rows, trialBalance: tb.rows, audit: au.rows, stats: st.rows[0] };
}
