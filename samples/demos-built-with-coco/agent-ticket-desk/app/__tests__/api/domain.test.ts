import { describe, expect, it } from 'vitest';
import { AGENTS, QUEUES, clampThreshold, parseFile, parseClaim, fillSql, FILE_SQL, MAX_TEXT, MAX_AI_CALLS_PER_CLICK, verdict, CLAIM_SQL } from '@/lib/domain';

describe('file-a-report input rules', () => {
  it('accepts normal text', () => { expect(parseFile({ text: 'Nightly load died at 2am' }).ok).toBe(true); });
  it('rejects empty, non-string and over-long text', () => {
    expect(parseFile({ text: '   ' }).ok).toBe(false);
    expect(parseFile({ text: 42 }).ok).toBe(false);
    expect(parseFile({ text: 'x'.repeat(MAX_TEXT + 1) }).ok).toBe(false);
    expect(parseFile(null).ok).toBe(false);
  });
  it('binds user text, never inlines it, and caps AI calls', () => {
    expect(FILE_SQL).toContain('AI_CLASSIFY(?');
    expect(FILE_SQL).toContain("AI_EMBED('snowflake-arctic-embed-l-v2.0', ?)");
    expect(MAX_AI_CALLS_PER_CLICK).toBeLessThanOrEqual(5);
  });
});
describe('what-if threshold', () => {
  it('clamps to [0.3, 1.0] and defaults bad input', () => {
    expect(clampThreshold('0.1')).toBe(0.3); expect(clampThreshold('5')).toBe(1);
    expect(clampThreshold('abc')).toBe(0.6); expect(clampThreshold('0.72')).toBe(0.72);
  });
  it('decides duplicate vs new ticket', () => {
    expect(verdict(0.71, 0.6)).toBe('duplicate'); expect(verdict(0.41, 0.6)).toBe('new');
  });
});
describe('claim command', () => {
  it('allow-lists agents and queues', () => {
    expect(parseClaim({ agent: AGENTS[0], queue: QUEUES[0] }).ok).toBe(true);
    expect(parseClaim({ agent: "x'; DROP", queue: QUEUES[0] }).ok).toBe(false);
    expect(parseClaim({ agent: AGENTS[0], queue: 'everything' }).ok).toBe(false);
    expect(CLAIM_SQL).toBe('CALL COCO_DEMOS.AGENT_TICKET_DESK.CLAIM_NEXT_TICKET(?, ?)');
  });
  it('fills binds for the code panel with quotes escaped', () => {
    expect(fillSql('SELECT ?, ?', ["it's", 0.6])).toBe("SELECT 'it''s', 0.6");
  });
});
