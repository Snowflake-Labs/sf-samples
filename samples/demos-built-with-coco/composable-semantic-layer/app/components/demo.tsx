// How it works + Show me the code: the tech-story views (rendered server- and client-side).
const BOX = 'rounded-lg border bg-card px-3 py-2 text-left shadow-sm';
function Box({ obj, feat, accent, warn }: { obj: string; feat: string; accent?: boolean; warn?: boolean }) {
  return (
    <div className={BOX + (accent ? ' border-[var(--brand)] border-2' : '') + (warn ? ' border-amber-500 border-dashed border-2' : '')}>
      <div className="font-mono text-[13px] font-semibold">{obj}</div>
      <div className="text-xs text-muted-foreground">{feat}</div>
    </div>
  );
}
const Arrow = ({ label }: { label?: string }) => (
  <div className="flex flex-col items-center justify-center px-1 text-muted-foreground">
    <svg width="34" height="14" viewBox="0 0 34 14" aria-hidden><path d="M0 7h28M22 1l7 6-7 6" fill="none" stroke="currentColor" strokeWidth="2" /></svg>
    {label && <span className="text-[10px] font-mono">{label}</span>}
  </div>
);
export function HowItWorks() {
  return (
    <div data-testid="how-it-works" className="space-y-4">
      <p className="text-sm">Net revenue is defined once in <b>SV_CORE_REVENUE</b>. Finance and sales <b>IMPORTS</b> it instead of copying it, so a rule change lands everywhere at query time. Cortex Analyst answers questions over any of the views.</p>
      <div className="flex flex-wrap items-center gap-1">
        <Box obj="SALES_ORDER + REVENUE_RULE" feat="tables; NULL_COUNT + DUPLICATE_COUNT DMFs" />
        <Arrow label="view" />
        <Box obj="RECOGNIZED_ORDER" feat="view: orders x rule" />
        <Arrow />
        <Box obj="SV_CORE_REVENUE" feat="semantic view: net_revenue, once" accent />
        <Arrow label="IMPORTS" />
        <div className="flex flex-col gap-1">
          <Box obj="SV_FINANCE" feat="IMPORTS all + ORDER_COST, gross_margin" accent />
          <Box obj="SV_SALES" feat="IMPORTS 2 dims, 2 metrics + avg_deal_size" accent />
        </div>
        <Arrow label="REST" />
        <Box obj="Cortex Analyst" feat="/api/v2/cortex/analyst/message" />
      </div>
      <div className="flex flex-wrap items-center gap-1">
        <Box obj="SALES_ORDER" feat="raw table" />
        <Arrow label="copy-paste" />
        <Box obj="SV_SALES_COPIED" feat="semantic view, own revenue rule, no imports" warn />
      </div>
    </div>
  );
}
const KW = /\b(SELECT|FROM|WITH|AS|WHERE|GROUP BY|ORDER BY|UPDATE|SET|OR|SEMANTIC_VIEW|DIMENSIONS|METRICS|IMPORTS|SUM|GET_DDL|SHOW SEMANTIC VIEWS IN SCHEMA|CREATE SEMANTIC VIEW|TABLES|RELATIONSHIPS|FACTS|POST)\b/g;
export function CodePanel({ sql }: { sql?: string }) {
  if (!sql) return '';
  const parts = sql.split(KW);
  return (
    <pre data-testid="code-panel" className="code-panel max-h-96 overflow-auto whitespace-pre-wrap rounded-lg bg-zinc-950 p-3 font-mono text-[12px] leading-relaxed text-zinc-100">
      {parts.map((p, i) => (i % 2 ? <span key={i} className="font-semibold text-violet-300">{p}</span> : <span key={i}>{p}</span>))}
    </pre>
  );
}
