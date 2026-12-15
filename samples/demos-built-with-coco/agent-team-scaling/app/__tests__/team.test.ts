import { describe, expect, it } from 'vitest';
import { clampItemId, clampTeamSize, HOW_IT_WORKS, msTo95, validateText, MAX_TEXT, EXTRACT_SQL, TEAM_SQL } from '../lib/team';

describe('team size input', () => {
  it('clamps to 1..40', () => { expect(clampTeamSize(0)).toBe(1); expect(clampTeamSize(999)).toBe(40); expect(clampTeamSize('7')).toBe(7); });
  it('falls back on junk', () => { expect(clampTeamSize('drop table')).toBe(10); });
});
describe('try-it text input', () => {
  it('accepts an invoice', () => { expect(validateText('Amount due $5').ok).toBe(true); });
  it('rejects empty and oversized input', () => { expect(validateText('').ok).toBe(false); expect(validateText('x'.repeat(MAX_TEXT + 1)).ok).toBe(false); expect(validateText(42).ok).toBe(false); });
  it('uses a bound parameter, one AI call', () => { expect(EXTRACT_SQL).toContain('?'); expect(EXTRACT_SQL.match(/AI_EXTRACT/g)?.length).toBe(1); });
});
describe('drill-down id', () => {
  it('only allows seeded ids', () => { expect(clampItemId(3)).toBe(3); expect(clampItemId(41)).toBeNull(); expect(clampItemId('1 or 1=1')).toBeNull(); });
});
describe('time to 95%', () => {
  it('finds the first point at 95% of final', () => { expect(msTo95([{ finish_ms: 1, solved: 10 }, { finish_ms: 2, solved: 19 }, { finish_ms: 3, solved: 20 }])).toBe(2); });
});
describe('how it works + code panel content', () => {
  it('has 6 boxes with real object names', () => { expect(HOW_IT_WORKS).toHaveLength(6); expect(HOW_IT_WORKS.map((b) => b.label)).toContain('TEAM_SCOREBOARD'); });
  it('team SQL is parameterized', () => { expect(TEAM_SQL.split('?').length - 1).toBe(1); });
});
