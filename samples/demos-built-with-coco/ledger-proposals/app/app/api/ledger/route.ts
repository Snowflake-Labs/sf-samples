import { ledgerState } from '@/lib/queries';
export const dynamic = 'force-dynamic';
export async function GET() {
  try { return Response.json(await ledgerState()); }
  catch (e) { console.error(e); return Response.json({ error: 'Could not read the ledger.' }, { status: 500 }); }
}
