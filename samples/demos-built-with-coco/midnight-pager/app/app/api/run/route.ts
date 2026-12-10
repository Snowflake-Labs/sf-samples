import { eventLines, lock, startPython } from '@/lib/agent';

export const dynamic = 'force-dynamic';

// Streams the agent's tool calls as NDJSON. One run at a time; no request input reaches the agent.
export async function POST() {
  if (lock.busy) return Response.json({ error: 'The agent is already running.' }, { status: 409 });
  lock.busy = true;
  const child = startPython('pager.py', ['--jsonl']);
  const enc = new TextEncoder();
  const carry = { rest: '' };
  const stream = new ReadableStream({
    start(controller) {
      let finished = false;
      const end = (line?: string) => {
        if (finished) return;
        finished = true; lock.busy = false;
        if (line) controller.enqueue(enc.encode(line + '\n'));
        controller.close();
      };
      child.stdout!.on('data', (b: Buffer) => {
        for (const l of eventLines(b.toString(), carry)) controller.enqueue(enc.encode(l + '\n'));
      });
      child.on('error', () => end(JSON.stringify({ type: 'error', text: 'Could not start the agent. Is Python set up? See the README.' })));
      child.on('close', (code) => {
        for (const l of eventLines('\n', carry)) controller.enqueue(enc.encode(l + '\n'));
        end(code === 0 ? undefined : JSON.stringify({ type: 'error', text: `The agent exited with code ${code}.` }));
      });
    },
    cancel() { child.kill(); lock.busy = false; },
  });
  return new Response(stream, { headers: { 'content-type': 'application/x-ndjson' } });
}
