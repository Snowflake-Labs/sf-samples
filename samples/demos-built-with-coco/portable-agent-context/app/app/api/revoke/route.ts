import { snowflake } from '@/lib/snowflake';
import { PACK_SQL, REVOKED_SQL, display, revokeSql } from '@/lib/sql';
import { validateRevokeRequest } from '@/lib/validate';
export const dynamic = 'force-dynamic';
export async function POST(req: Request) {
  const body = await req.json().catch(() => ({}));
  try {
    const [items, revoked] = await Promise.all([snowflake.query<Record<string, string>>(PACK_SQL), snowflake.query<Record<string, string>>(REVOKED_SQL)]);
    const known = [...items.rows.map((r) => r.ITEM_ID), ...revoked.rows.map((r) => r.ITEM_ID)];
    const v = validateRevokeRequest(body, known);
    if (!v.ok) return Response.json({ error: v.error }, { status: 400 });
    const { sql, binds } = revokeSql(v.value.action, v.value.itemId);
    if (v.value.action === 'revoke' && revoked.rows.some((r) => r.ITEM_ID === v.value.itemId)) return Response.json({ ok: true, sql: display(sql, binds) });
    await snowflake.query(sql, { binds });
    return Response.json({ ok: true, sql: display(sql, binds) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not change the revocation.' }, { status: 500 }); }
}
