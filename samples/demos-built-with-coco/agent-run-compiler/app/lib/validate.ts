export const MAX_TEXT = 4000;
export const CONDITIONS = ['new', 'opened', 'damaged'] as const;
export const TIERS = ['standard', 'gold'] as const;
export type DecideInput = { amount: number; days: number; condition: (typeof CONDITIONS)[number]; tier: (typeof TIERS)[number] };

const clamp = (n: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, n));
export const clampRepeats = (n: number) => clamp(Math.round(Number(n) || 0), 1, 1000);

export function parseDecideInput(body: unknown): { ok: true; value: DecideInput } | { ok: false; error: string } {
  const b = (body ?? {}) as Record<string, unknown>;
  const amount = Number(b.amount), days = Number(b.days);
  if (!Number.isFinite(amount) || !Number.isFinite(days)) return { ok: false, error: 'Amount and days must be numbers.' };
  const condition = String(b.condition ?? ''), tier = String(b.tier ?? '');
  if (condition.length > MAX_TEXT || tier.length > MAX_TEXT) return { ok: false, error: 'Input too long.' };
  if (!(CONDITIONS as readonly string[]).includes(condition)) return { ok: false, error: 'Unknown item condition.' };
  if (!(TIERS as readonly string[]).includes(tier)) return { ok: false, error: 'Unknown customer tier.' };
  return { ok: true, value: { amount: clamp(Math.round(amount), 1, 5000), days: clamp(Math.round(days), 0, 365), condition: condition as DecideInput['condition'], tier: tier as DecideInput['tier'] } };
}
