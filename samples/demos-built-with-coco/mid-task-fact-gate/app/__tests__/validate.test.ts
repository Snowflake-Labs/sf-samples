import { describe, expect, it } from 'vitest';
import { parseRunInput, clampTolerance, MAX_TEXT } from '@/lib/validate';

describe('parseRunInput', () => {
  it('accepts a valid request', () => {
    expect(parseRunInput({ taskId: 'T19', note: 'price is now $90', models: ['llama3.1-8b'] })).toEqual({ ok: true, value: { taskId: 'T19', note: 'price is now $90', models: ['llama3.1-8b'] } });
  });
  it('rejects unknown tasks and models (allow-list)', () => {
    expect(parseRunInput({ taskId: "T01'; DROP", note: 'x', models: ['llama3.1-8b'] }).ok).toBe(false);
    expect(parseRunInput({ taskId: 'T01', note: 'x', models: ['gpt-evil'] }).ok).toBe(false);
  });
  it('caps AI calls per click at 2 models and dedupes', () => {
    const r = parseRunInput({ taskId: 'T01', note: 'x', models: ['llama3.1-8b', 'claude-sonnet-4-5', 'llama3.1-8b', 'mistral-large2'] });
    expect(r.ok && r.value.models).toEqual(['llama3.1-8b', 'claude-sonnet-4-5']);
  });
  it('rejects empty and oversize notes', () => {
    expect(parseRunInput({ taskId: 'T01', note: '', models: ['llama3.1-8b'] }).ok).toBe(false);
    expect(parseRunInput({ taskId: 'T01', note: 'x'.repeat(MAX_TEXT + 1), models: ['llama3.1-8b'] }).ok).toBe(false);
  });
  it('clamps tolerance', () => { expect(clampTolerance(-3)).toBe(0); expect(clampTolerance(900)).toBe(100); expect(clampTolerance('abc')).toBe(0); });
});
