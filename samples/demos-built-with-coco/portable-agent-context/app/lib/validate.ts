export const MAX_QUESTION_CHARS = 4000;
export const MAX_AI_CALLS_PER_CLICK = 2;
export const AGENTS = ['SALES_COPILOT', 'FINANCE_ANALYST'] as const;
const ITEM_ID = /^[A-Z]-[A-Z0-9-]{2,24}$/;

export type Result<T> = { ok: true; value: T } | { ok: false; error: string };

export function validateQuestion(input: unknown): Result<string> {
  if (typeof input !== 'string') return { ok: false, error: 'Question must be text.' };
  const v = input.trim().slice(0, MAX_QUESTION_CHARS);
  if (!v) return { ok: false, error: 'Type a question first.' };
  return { ok: true, value: v };
}

export function validateRevokeRequest(
  body: unknown,
  knownIds: string[],
): Result<{ itemId: string; action: 'revoke' | 'restore' }> {
  const b = (body ?? {}) as { itemId?: unknown; action?: unknown };
  if (b.action !== 'revoke' && b.action !== 'restore') return { ok: false, error: 'Unknown action.' };
  if (typeof b.itemId !== 'string' || !ITEM_ID.test(b.itemId) || !knownIds.includes(b.itemId))
    return { ok: false, error: 'Unknown context item.' };
  return { ok: true, value: { itemId: b.itemId, action: b.action } };
}
