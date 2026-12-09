# Domain: Quantum-risk crypto inventory

**Bounded context:** Post-quantum migration planning. Given crypto usage found across systems, decide which data is exposed to "harvest now, decrypt later" and rank the migration backlog.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Crypto finding | One config line or code snippet that uses cryptography, in a system, at a path. |
| Algorithm family | RSA, ECC, POST_QUANTUM (ML-KEM/ML-DSA/SLH-DSA/hybrid) or SYMMETRIC. |
| Quantum-vulnerable | Family is RSA or ECC (breakable by Shor's algorithm on a large quantum computer). |
| Data shelf life | Years the protected data must stay secret. |
| Migration time | Years to move this usage to post-quantum crypto. |
| Quantum horizon | Assumed years until a cryptographically relevant quantum computer (what-if input). |
| Exposed | Quantum-vulnerable AND shelf life + migration time > quantum horizon (Mosca's inequality). |
| Migration backlog | All findings with their family, exposure math and status, ranked. |

## Model
- **Entity** `CryptoFinding` (id, system, path, snippet, data class, shelf life, migration years).
- **Value objects** `AlgorithmFamily`, `QuantumHorizon` (1..30 years, clamped).
- **Aggregate** `MigrationBacklog` (findings + labels; invariant: only RSA/ECC can be exposed).
- **Domain events** `FindingDiscovered` (row in CRYPTO_FINDING), `AlgorithmLabeled` (row in ALGORITHM_LABEL), `BacklogRefreshed` (dynamic table refresh).

## Mapping to Snowflake (COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY)
| Domain | Object |
|---|---|
| CryptoFinding | table `CRYPTO_FINDING` |
| AlgorithmLabeled | table `ALGORITHM_LABEL` (filled by AI_CLASSIFY) |
| Label quality invariant | DMF `UNLABELED_FINDINGS` attached to ALGORITHM_LABEL |
| MigrationBacklog | dynamic table `MIGRATION_BACKLOG` |
| Exposure at a horizon | SQL UDF `EXPOSED_COUNT(years_to_quantum)` |
| UI | `app/` (lib/inventory.ts holds the same rules) |
