'use client';
// Error states that explain the fix. classifyError() maps the common Snowflake failures to a plain title,
// what happened, and the statement to run; anything unrecognized still shows the raw message and a retry.
import type { CSSProperties } from 'react';
import { Sql } from './sql';

export type Explained = { kind: string; title: string; why: string; fix?: string; fixLabel?: string };

export function classifyError(raw: string): Explained {
  const m = raw || 'Unknown error';
  if (/no active warehouse|warehouse .*(suspended|does not exist)|object does not exist.*warehouse/i.test(m))
    return { kind: 'warehouse', title: 'No warehouse to run on', why: 'The app’s warehouse is suspended, missing, or not usable by this role.', fixLabel: 'Resume it, or point the app at another warehouse', fix: 'ALTER WAREHOUSE <your_warehouse> RESUME;\n-- or: set SNOWFLAKE_WAREHOUSE to a warehouse this role can use' };
  if (/cross[- ]region|model .*(not available|unavailable|not supported|not found)|unknown model|unsupported model/i.test(m))
    return { kind: 'model', title: 'This model isn’t available in your region', why: 'The AI model the demo uses isn’t hosted in your account’s region, and cross-region inference is off.', fixLabel: 'Allow cross-region inference (account admin)', fix: "ALTER ACCOUNT SET CORTEX_ENABLED_CROSS_REGION = 'ANY_REGION';" };
  if (/insufficient privileges|not authorized|does not exist or not authorized|access denied|permission/i.test(m))
    return { kind: 'privileges', title: 'This role can’t see the demo objects', why: 'The objects exist, but the current role has no grant on them (or they were never created in this account).', fixLabel: 'Grant access, or run the setup SQL first', fix: 'GRANT USAGE ON DATABASE <db> TO ROLE <role>;\nGRANT USAGE ON SCHEMA <db>.<schema> TO ROLE <role>;\nGRANT SELECT ON ALL TABLES IN SCHEMA <db>.<schema> TO ROLE <role>;' };
  if (/token|expired|authenticat|jwt|session (no longer exists|expired)|390114|390195/i.test(m))
    return { kind: 'auth', title: 'Your Snowflake session expired', why: 'The connection’s token is no longer valid.', fixLabel: 'Reconnect', fix: 'snow connection test   # then restart the app' };
  if (/econnrefused|enotfound|fetch failed|network|timed? ?out|socket hang up|getaddrinfo/i.test(m))
    return { kind: 'network', title: 'Can’t reach Snowflake', why: 'The app couldn’t open a connection: a network rule, a proxy, or the account URL.', fixLabel: 'Check the connection from the same machine', fix: 'snow connection test' };
  return { kind: 'unknown', title: 'Something went wrong', why: m };
}

export function ErrorState({ error, accent, onRetry }: { error: string; accent: string; onRetry?: () => void }) {
  const e = classifyError(error);
  return (
    <div className="stage grid min-h-screen place-items-center p-6" style={{ '--accent-stage': accent } as CSSProperties} data-testid="error-state" data-kind={e.kind}>
      <div className="stage-panel stage-in w-full max-w-[640px] p-6">
        <div className="text-[11px] font-semibold uppercase tracking-[.2em] text-[var(--bad)]">Couldn’t load the demo</div>
        <h1 className="mt-2 text-2xl font-bold tracking-tight">{e.title}</h1>
        <p className="mt-2 text-[14px] leading-relaxed stage-dim">{e.why}</p>
        {e.fix && (<>
          <div className="mt-5 text-[10px] font-semibold uppercase tracking-[.18em] stage-dim">{e.fixLabel}</div>
          <div className="mt-2 overflow-x-auto rounded-xl bg-black/30 p-3 text-[12.5px]"><Sql sql={e.fix} /></div>
        </>)}
        {e.kind !== 'unknown' && <details className="mt-4 text-xs stage-dim"><summary className="cursor-pointer">Raw error</summary><pre className="mt-2 whitespace-pre-wrap font-mono">{error}</pre></details>}
        <button className="stage-btn mt-5" onClick={onRetry ?? (() => window.location.reload())}>Try again</button>
      </div>
    </div>
  );
}
