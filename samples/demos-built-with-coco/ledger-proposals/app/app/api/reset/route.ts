import { SCHEMA } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Restores seed state: keeps the 40 AI proposals, clears all reviews. Touches only this demo's tables.
export async function POST() {
  try {
    await snowflake.query(`DELETE FROM ${SCHEMA}.GL_ENTRY`);
    await snowflake.query(`DELETE FROM ${SCHEMA}.AUDIT_EVENT WHERE event <> 'PROPOSED'`);
    await snowflake.query(`UPDATE ${SCHEMA}.GL_PROPOSAL SET status='PROPOSED', final_account=NULL, reviewer=NULL, reviewed_at=NULL`);
    await snowflake.query(`ALTER DYNAMIC TABLE ${SCHEMA}.TRIAL_BALANCE REFRESH`);
    return Response.json({ ok: true });
  } catch (e) { console.error(e); return Response.json({ error: 'Reset failed.' }, { status: 500 }); }
}
