import { describe, expect, it } from 'vitest';
import { askSql, revokeSql } from '@/lib/sql';

describe('server SQL uses bind parameters', () => {
  it('ask statement binds agent and question', () => {
    const { sql, binds } = askSql('SALES_COPILOT', "it's fine");
    expect(sql).toContain('?');
    expect(sql).not.toContain("it's fine");
    expect(binds).toEqual(['SALES_COPILOT', "it's fine"]);
  });
  it('revoke and restore statements bind the item id', () => {
    expect(revokeSql('revoke', 'S-QBR').binds).toEqual(['S-QBR']);
    expect(revokeSql('restore', 'S-QBR').sql).toMatch(/^DELETE FROM COCO_DEMOS\.PORTABLE_AGENT_CONTEXT\.CONTEXT_REVOCATION/);
  });
});
