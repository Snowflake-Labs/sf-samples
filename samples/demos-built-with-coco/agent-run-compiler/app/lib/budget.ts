// Each recompile is one AI call; cap them per server process.
export const MAX_RECOMPILES = 5;
let used = 0;
export function resetRecompileBudget() { used = 0; }
export function takeRecompile(): boolean { if (used >= MAX_RECOMPILES) return false; used++; return true; }
