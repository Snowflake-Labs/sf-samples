export const MAX_TEXT = 4000;
export const MODELS = ['llama3.1-8b', 'claude-sonnet-4-5'] as const;
export const TASK_IDS = Array.from({ length: 24 }, (_, i) => `T${String(i + 1).padStart(2, '0')}`);
export type RunInput = { taskId: string; note: string; models: string[] };

export const clampTolerance = (n: unknown) => Math.min(100, Math.max(0, Math.round(Number(n) || 0)));

export function parseRunInput(body: unknown): { ok: true; value: RunInput } | { ok: false; error: string } {
  const b = (body ?? {}) as Record<string, unknown>;
  const taskId = String(b.taskId ?? '');
  if (!TASK_IDS.includes(taskId)) return { ok: false, error: 'Unknown task.' };
  const note = String(b.note ?? '').trim();
  if (!note) return { ok: false, error: 'Type a mid-task update.' };
  if (note.length > MAX_TEXT) return { ok: false, error: `Keep the update under ${MAX_TEXT} characters.` };
  const raw = Array.isArray(b.models) ? b.models.map(String) : [];
  const models = [...new Set(raw)].filter((m) => (MODELS as readonly string[]).includes(m)).slice(0, 2);
  if (!models.length) return { ok: false, error: 'Pick a model.' };
  return { ok: true, value: { taskId, note, models } };
}
