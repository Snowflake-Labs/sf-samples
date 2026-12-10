import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { DEMO_ROOT } from '@/lib/agent';

export const dynamic = 'force-dynamic';

// The one file the agent writes; the path is fixed, never taken from the request.
export async function GET() {
  try {
    return Response.json({ markdown: await readFile(path.join(DEMO_ROOT, 'out', 'POSTMORTEM.md'), 'utf8') });
  } catch {
    return Response.json({ markdown: null });
  }
}
