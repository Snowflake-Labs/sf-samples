# Domain: Entity resolution (blocked semantic join)

## Bounded context
**Party matching** for a fictional distributor, Larkspur Supply Co. Two systems (CRM and BILLING) each hold their own
records of the same business customers. The job: decide which records are the same real company without asking a
model about every possible pair.

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Party record | One row about a company in one source system (name, address, contact). |
| Entity | The real company. Gold `ENTITY_ID` is known only for grading. |
| Lookalike | A different entity whose record looks similar (same brand word, same city). |
| Pair | Two party records. N records give N(N-1)/2 possible pairs. |
| Naive semantic join | Asking the model about every pair. |
| Blocking | Cheap step that keeps only each record's K nearest neighbours by embedding similarity. |
| Candidate pair | A pair that survives blocking. |
| Match decision | The model's yes/no verdict (AI_FILTER) on one candidate pair. |
| Gold pair | Two records of the same entity. |
| Precision / recall | Of pairs called "same", how many are gold / of gold pairs, how many were found. |

## Entities, value objects, aggregates
- **PartyRecord** (entity): `RECORD_ID`, `SOURCE`, `NAME`, `ADDRESS`, `CONTACT`, gold `ENTITY_ID`.
- **Embedding** (value object): `VECTOR(FLOAT, 1024)` from AI_EMBED, one per record.
- **Pair similarity** (value object): cosine similarity of two embeddings, all pairs, plain SQL.
- **CandidatePair** (aggregate root of a match): pair + neighbour rank (1..3) + similarity.
- **MatchDecision** (entity): AI_FILTER verdict for a candidate pair, with latency of the batch.
- **MatchScoreboard** (read model): precision, recall and model calls per approach.

## Domain events
`RecordsLoaded` → `RecordsEmbedded` → `PairsBlocked` → `PairsDecided` → `ScoreboardRefreshed`.
A viewer can trigger `RecordProbed` (live: embed one new record, block to 3 neighbours, decide 3 pairs).

## Mapping to Snowflake (schema `COCO_DEMOS.BLOCKED_ENTITY_MATCH`)
| Domain | Object |
| --- | --- |
| PartyRecord | table `PARTY_RECORD` |
| Embedding | table `RECORD_EMBEDDING` (AI_EMBED) |
| Pair similarity | view `PAIR_SIMILARITY` (VECTOR_COSINE_SIMILARITY) |
| CandidatePair | view `CANDIDATE_PAIR` (top-K per record, K ≤ 3) |
| MatchDecision | table `MATCH_DECISION` (AI_FILTER) |
| Gold pairs | view `GOLD_PAIR` |
| MatchScoreboard | dynamic table `MATCH_SCOREBOARD` |
| Run receipts | table `RUN_LOG` |
