# Domain: Migration equivalence

**Bounded context:** proving that legacy SQL Server queries converted to Snowflake SQL behave the same, not just that they compile.

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Legacy routine | One SQL Server (T-SQL) query from the old warehouse, with a known business purpose |
| Behavior trap | A SQL Server default that silently changes results when copied literally (case-insensitive collation, trailing-space-insensitive compare and LEN, integer division, integer AVG, CAST to INT truncation, DATEFIRST 7) |
| Control | A routine with no trap; a literal conversion should pass |
| Reference result | What SQL Server returns, written once as hand-checked Snowflake SQL that emulates SQL Server semantics |
| Conversion | One AI-produced Snowflake query for a routine under one prompt strategy |
| Prompt strategy | LITERAL (translate syntax) or SEMANTICS (translate and preserve SQL Server default behavior) |
| Compiles | The conversion runs without error |
| Equivalent | Same row count and an empty symmetric EXCEPT against the reference result |
| Equivalence suite | The executable check run over every conversion |
| Scoreboard | Per strategy: converted, compiles, equivalent |

## Entities, value objects, aggregates
- Aggregate **LegacyRoutine** (routine_id, purpose, tsql, reference_sql, trap) -> table `LEGACY_ROUTINES`
- Entity **Conversion** (routine_id, strategy, snowflake_sql, model) -> table `CONVERSIONS`
- Value object **EquivalenceVerdict** (compiles, row counts, diff rows, equivalent, error) -> table `EQUIVALENCE_RESULTS`
- Read model **Scoreboard** -> dynamic table `SCOREBOARD`
- Seed data (fictional retailer "Northwind Parts"): `CUSTOMERS`, `ORDERS`

## Domain events
- `RoutineConverted` -> row in CONVERSIONS (procedure `CONVERT_ROUTINES`)
- `EquivalenceChecked` -> row in EQUIVALENCE_RESULTS (procedure `RUN_EQUIVALENCE_SUITE`)
- `ScoreboardRefreshed` -> dynamic table refresh
