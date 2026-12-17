import { describe, expect, it } from 'vitest';
import {
  JUDGES, MAX_AI_CALLS_PER_CLICK, MAX_INPUT_CHARS, MAX_STEPS, fillSql, judgeSql, parseJudgeRequest, parseRunId, parseTrace, toTranscript, toVerdict,
} from '@/lib/domain';

const TRACE = 'user/message: Cancel order Z-4410\nagent/tool_call: cancel_order(order_id=\'Z-4401\')\ntool/tool_result: {"status":"cancelled"}';

describe('trace parsing', () => {
  it('reads actor/kind prefixes and numbers steps like RUN_TRANSCRIPT', () => {
    const steps = parseTrace(TRACE);
    expect(steps.map((s) => s.actor)).toEqual(['user', 'agent', 'tool']);
    expect(toTranscript(steps).split('\n')[1]).toBe("[step 2] agent/tool_call: cancel_order(order_id='Z-4401')");
  });
  it('treats unknown prefixes as agent messages and strips existing step numbers', () => {
    expect(parseTrace('[step 3] robot/thing: hi')[0]).toEqual({ actor: 'agent', kind: 'message', content: 'robot/thing: hi' });
  });
});

describe('judge request (Try it)', () => {
  it('accepts a trace and allow-listed judges', () => {
    const r = parseJudgeRequest({ trace: TRACE, judges: ['small', 'large'] });
    expect(r.ok && r.value.judges).toEqual(['small', 'large']);
    expect(r.ok && r.value.steps).toBe(3);
  });
  it('rejects unknown judges, short traces and too many steps', () => {
    expect(parseJudgeRequest({ trace: TRACE, judges: ["small'); DROP TABLE FAILED_RUN;--"] }).ok).toBe(false);
    expect(parseJudgeRequest({ trace: 'just one line', judges: ['small'] }).ok).toBe(false);
    expect(parseJudgeRequest({ trace: Array(MAX_STEPS + 1).fill('agent/message: x').join('\n'), judges: ['small'] }).ok).toBe(false);
    expect(parseJudgeRequest(null).ok).toBe(false);
  });
  it('caps AI calls per click and input length', () => {
    expect(MAX_AI_CALLS_PER_CLICK).toBeLessThanOrEqual(5);
    expect(parseJudgeRequest({ trace: TRACE, judges: ['small', 'large', 'small', 'large'] }).ok).toBe(true); // de-duplicated to 2
    const long = parseJudgeRequest({ trace: TRACE + '\nagent/message: ' + 'x'.repeat(10000), judges: ['small'] });
    expect(long.ok && long.value.transcript.length).toBeLessThanOrEqual(MAX_INPUT_CHARS + 100);
  });
  it('only ever calls the two judge UDFs', () => {
    expect(judgeSql('small')).toContain('FIND_FAILURE_STEP_SMALL(?)');
    expect(Object.values(JUDGES)).toEqual(['FIND_FAILURE_STEP_SMALL', 'FIND_FAILURE_STEP_LARGE']);
  });
});

describe('drill-down and verdicts', () => {
  it('clamps run ids to the seeded range', () => {
    expect(parseRunId('7')).toBe(7);
    expect(parseRunId('0')).toBeNull();
    expect(parseRunId('31')).toBeNull();
    expect(parseRunId('1 OR 1=1')).toBeNull();
  });
  it('reads the UDF object and survives malformed output', () => {
    expect(toVerdict('{"step":2,"kind":"WRONG_ARG","reason":"wrong id","usage":{"prompt_tokens":900,"completion_tokens":60}}'))
      .toEqual({ step: 2, kind: 'WRONG_ARG', reason: 'wrong id', promptTokens: 900, completionTokens: 60 });
    expect(toVerdict('not json').step).toBeNull();
  });
  it('fills bound values for display only', () => {
    expect(fillSql('SELECT f(?)', ["it's"])).toBe("SELECT f('it''s')");
  });
});
