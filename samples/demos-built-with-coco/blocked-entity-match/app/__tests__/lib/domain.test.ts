import { describe, expect, it } from 'vitest';
import { blockingStats, clampThreshold, fillSql, parseProbe, pairsNaive, MAX_PROBE_CALLS } from '@/lib/domain';

describe('domain helpers', () => {
  it('counts all unordered pairs', () => { expect(pairsNaive(60)).toBe(1770); expect(pairsNaive(1)).toBe(0); });
  it('clamps the similarity threshold to 0.50-0.95 and rejects junk', () => {
    expect(clampThreshold('0.2')).toBe(0.5); expect(clampThreshold(2)).toBe(0.95); expect(clampThreshold('abc')).toBe(0.65); expect(clampThreshold('0.71')).toBe(0.71);
  });
  it('blocking stats keep only pairs within K and count gold covered', () => {
    const pairs = [{ BEST_RANK: 1, GOLD: true }, { BEST_RANK: 2, GOLD: false }, { BEST_RANK: 3, GOLD: true }];
    expect(blockingStats(pairs, 1)).toEqual({ candidates: 1, goldCovered: 1 });
    expect(blockingStats(pairs, 3)).toEqual({ candidates: 3, goldCovered: 2 });
    expect(blockingStats(pairs, 9)).toEqual({ candidates: 3, goldCovered: 2 });
  });
  it('parses a probe record, caps length, rejects short input', () => {
    expect(parseProbe({ text: 'x' }).ok).toBe(false);
    expect(parseProbe(null).ok).toBe(false);
    const p = parseProbe({ text: 'A'.repeat(5000) }); expect(p.ok && p.value.text.length).toBe(4000);
  });
  it('the live probe stays within 5 model calls', () => { expect(MAX_PROBE_CALLS).toBeLessThanOrEqual(5); });
  it('fillSql shows bound values quoted, in order', () => {
    expect(fillSql('SELECT ?, ?', ["it's", 3])).toBe("SELECT 'it''s', 3");
  });
});
