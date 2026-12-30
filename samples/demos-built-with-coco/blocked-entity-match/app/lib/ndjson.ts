// NDJSON streaming for live AI runs: the route writes one JSON event per line as each real phase
// finishes; the client reads them as they arrive. No timers: every timing shown is measured.

/** Server: build a streaming Response from an async producer that calls send(event). */
export function ndjsonResponse(produce: (send: (e: unknown) => void) => Promise<void>): Response {
  const enc = new TextEncoder();
  const body = new ReadableStream<Uint8Array>({
    async start(ctrl) {
      const send = (e: unknown) => ctrl.enqueue(enc.encode(JSON.stringify(e) + '\n'));
      try { await produce(send); } catch (err) { console.error(err); send({ type: 'error', error: 'The run failed. Try again.' }); }
      ctrl.close();
    },
  });
  return new Response(body, { headers: { 'content-type': 'application/x-ndjson', 'cache-control': 'no-store' } });
}

/** Split a growing text buffer into complete JSON lines; returns parsed events and the unfinished tail. */
export function splitNdjson(buf: string): { events: unknown[]; rest: string } {
  const lines = buf.split('\n');
  const rest = lines.pop() ?? '';
  return { events: lines.filter((l) => l.trim()).map((l) => JSON.parse(l)), rest };
}

/** Client: POST and call onEvent for every event as it streams in. */
export async function streamJson(url: string, body: unknown, onEvent: (e: unknown) => void): Promise<void> {
  const res = await fetch(url, { method: 'POST', body: JSON.stringify(body) });
  if (!res.body) throw new Error('no stream');
  const reader = res.body.getReader(); const dec = new TextDecoder(); let buf = '';
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    const r = splitNdjson(buf + dec.decode(value, { stream: true }));
    buf = r.rest; r.events.forEach(onEvent);
  }
  if (buf.trim()) onEvent(JSON.parse(buf));
}
