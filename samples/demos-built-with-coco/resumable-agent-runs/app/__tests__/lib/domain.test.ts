import { describe, expect, it } from 'vitest';
import { fillSql, isRunId, num, parseLive, planResume, repeats, tally } from '@/lib/domain';

const PLAYBOOK = [1, 2, 3, 4, 5].map((n) => ({ STEP_NO: n, REPLAY_SAFE: n !== 4 }));
describe('planResume (mirrors RESUME_RUN)', () => {
  it('reuses completed steps and runs the rest', () => {
    const a = [{ STEP_NO: 1, STATUS: 'STARTED' as const }, { STEP_NO: 1, STATUS: 'COMPLETED' as const }, { STEP_NO: 2, STATUS: 'COMPLETED' as const }];
    expect(planResume(PLAYBOOK, a).map((x) => x.action)).toEqual(['reuse', 'reuse', 'run', 'run', 'run']);
  });
  it('holds a timed-out step that is not replay-safe and stops there', () => {
    const a = [1, 2, 3].map((n) => ({ STEP_NO: n, STATUS: 'COMPLETED' as const })).concat([{ STEP_NO: 4, STATUS: 'STARTED' as const }]);
    expect(planResume(PLAYBOOK, a)).toEqual([{ step: 1, action: 'reuse' }, { step: 2, action: 'reuse' }, { step: 3, action: 'reuse' }, { step: 4, action: 'hold' }]);
  });
  it('re-runs a started step that is replay-safe', () => {
    expect(planResume(PLAYBOOK, [{ STEP_NO: 1, STATUS: 'STARTED' }])[0].action).toBe('run');
  });
});
describe('parseLive', () => {
  it('rejects short text', () => expect(parseLive({ text: 'hi' }).ok).toBe(false));
  it('clamps the crash point and caps the text', () => {
    const r = parseLive({ text: 'x'.repeat(9000), crashAfter: 99, timeout: true });
    expect(r.ok && r.value.crashAfter).toBe(4); expect(r.ok && r.value.text.length).toBe(4000); expect(r.ok && r.value.timeout).toBe(false);
  });
  it('allows a timeout only when the crash lands on the refund', () => {
    const r = parseLive({ text: 'refund my order please', crashAfter: 3, timeout: true });
    expect(r.ok && r.value.timeout).toBe(true);
    const bad = parseLive({ text: 'refund my order please', crashAfter: 'abc' });
    expect(bad.ok && bad.value.crashAfter).toBe(3);
  });
});
describe('tally and repeats', () => {
  const fx = [
    { LANE: 'ATTEMPT1', TOOL: 'classify_request', KIND: 'model' }, { LANE: 'ATTEMPT1', TOOL: 'issue_refund', KIND: 'side_effect' },
    { LANE: 'RESTART', TOOL: 'classify_request', KIND: 'model' }, { LANE: 'RESTART', TOOL: 'issue_refund', KIND: 'side_effect' },
    { LANE: 'RESTART', TOOL: 'get_approval', KIND: 'approval' }, { LANE: 'JOURNAL', TOOL: 'notify_customer', KIND: 'side_effect' },
  ];
  it('counts effects per lane', () => expect(tally(fx, 'RESTART')).toEqual({ refunds: 1, approvals: 1, modelCalls: 1, emails: 0 }));
  it('counts only repeats of things attempt 1 already did', () => {
    expect(repeats(fx, 'RESTART')).toEqual({ refunds: 1, approvals: 0, modelCalls: 1, emails: 0 });
    expect(repeats(fx, 'JOURNAL')).toEqual({ refunds: 0, approvals: 0, modelCalls: 0, emails: 0 });
  });
});
describe('helpers', () => {
  it('accepts only stored or app-generated run ids', () => {
    expect(isRunId('R04')).toBe(true); expect(isRunId('L1234567890')).toBe(true);
    expect(isRunId("R04'; DROP TABLE x")).toBe(false); expect(isRunId(null)).toBe(false);
  });
  it('converts numeric strings', () => expect(num({ A: '12', B: 'x', C: true })).toEqual({ A: 12, B: 'x', C: true }));
  it('fills binds for display', () => expect(fillSql('CALL X(?, ?, ?)', ['a\'b', 3, true])).toBe("CALL X('a''b', 3, true)"));
});
