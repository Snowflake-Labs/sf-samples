// Domain rules and SQL for the quantum-risk crypto inventory. Pure: no Snowflake access here.
export const SCHEMA = 'COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY';
export const FAMILIES = ['RSA', 'ECC', 'POST_QUANTUM', 'SYMMETRIC'] as const;
export type AlgorithmFamily = (typeof FAMILIES)[number];
export const QUANTUM_VULNERABLE: AlgorithmFamily[] = ['RSA', 'ECC'];
export const MAX_SNIPPET = 4000;

/** Years until a cryptographically relevant quantum computer: clamp to 1..30. */
export function clampYears(v: unknown): number {
  const n = Math.round(Number(v));
  if (!Number.isFinite(n)) return 10;
  return Math.min(30, Math.max(1, n));
}

export function validateSnippet(v: unknown): { ok: true; snippet: string } | { ok: false; error: string } {
  if (typeof v !== 'string' || v.trim().length === 0) return { ok: false, error: 'Paste a config line or code snippet.' };
  if (v.length > MAX_SNIPPET) return { ok: false, error: `Keep it under ${MAX_SNIPPET} characters.` };
  return { ok: true, snippet: v };
}

/** Mosca's inequality: exposed when shelf life + migration time exceeds the quantum horizon. */
export function isExposed(family: string, shelfLife: number, migration: number, years: number): boolean {
  return QUANTUM_VULNERABLE.includes(family as AlgorithmFamily) && shelfLife + migration > years;
}

export const BACKLOG_SQL = `SELECT finding_id, system_name, source_path, snippet, data_class,
       data_shelf_life_years, migration_years, predicted_family, quantum_vulnerable,
       years_protection_needed,
       quantum_vulnerable AND years_protection_needed > ? AS exposed
FROM ${SCHEMA}.MIGRATION_BACKLOG
ORDER BY exposed DESC, years_protection_needed DESC, finding_id`;

export const ACCURACY_SQL = `SELECT COUNT(*) AS total, COUNT_IF(l.predicted_family = f.expected_family) AS correct
FROM ${SCHEMA}.ALGORITHM_LABEL l JOIN ${SCHEMA}.CRYPTO_FINDING f USING (finding_id)`;

export const CLASSIFY_SQL = `SELECT AI_CLASSIFY(?, [
  {'label':'RSA','description':'RSA keys, certificates or signatures (RS256, genrsa, rsa2048)'},
  {'label':'ECC','description':'Elliptic-curve crypto: ECDSA, ECDH, Ed25519, X25519, P-256, ES256 (classical only)'},
  {'label':'POST_QUANTUM','description':'ML-KEM, ML-DSA, SLH-DSA, Kyber, or hybrid post-quantum key exchange'},
  {'label':'SYMMETRIC','description':'AES, ChaCha20, HMAC or hashes only; no public-key crypto'}],
  {'task_description':'Which public-key algorithm family does this crypto config or code line use? If it has both a PQ and classical part, choose POST_QUANTUM.'}
):labels[0]::STRING AS family`;

/** Fill bound parameters for display only ("Show me the code"); never executed. */
export function fillBinds(sql: string, binds: (string | number)[]): string {
  let i = 0;
  return sql.replace(/\?/g, (m) => {
    if (i >= binds.length) return m; // a literal '?' inside a string, not a bind
    const b = binds[i++];
    return typeof b === 'number' ? String(b) : `'${String(b).replace(/'/g, "''")}'`;
  });
}
