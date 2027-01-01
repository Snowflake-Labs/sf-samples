# Domain: metadata is content

**Bounded context:** Vendor telemetry export. A product team sends "just metadata" about user sessions (chat titles, page URLs, location) to an outside fraud or analytics vendor. The export contract decides what may leave.

## Ubiquitous language
- **Session metadata**: one record per user session: chat title, page URL, city, timestamp. Treated as "not content" by habit.
- **Revealing topic**: the sensitive subject a title gives away (health, money, legal, family, none).
- **Personal detail**: a name, email, phone, address or ID inside a field.
- **Export contract**: the rules applied before a record leaves: redact personal details, replace revealing titles with their topic, strip URL query strings, coarsen location to country.
- **Vendor feed**: what the vendor actually receives.
- **Leak**: a vendor-feed row that still identifies a person or reveals a sensitive topic.

## Entities, value objects, aggregates
- Entity `SessionMetadata` (SESSION_ID) -> table `SESSION_METADATA`.
- Value object `Finding` (topic, has_personal_detail, redacted title) -> table `METADATA_FINDINGS`.
- Aggregate `VendorFeed` (the export contract applied) -> dynamic table `VENDOR_FEED`.
- Value object `LeakCheck` -> table `LEAK_CHECKS` (AI_FILTER verdict per row, raw and exported).

## Domain events
- `MetadataCaptured` (seed insert), `MetadataScanned` (findings written), `FeedRefreshed` (dynamic table refresh), `LeakChecked` (leak checks written).

## Mapping
| Domain | Snowflake object |
| --- | --- |
| Session metadata | COCO_DEMOS.METADATA_IS_CONTENT.SESSION_METADATA |
| Findings | METADATA_FINDINGS (AI_CLASSIFY + AI_REDACT) |
| Vendor feed | VENDOR_FEED (dynamic table, plain SQL contract) |
| Leak check | LEAK_CHECKS (AI_FILTER) |
| Scoreboard | EXPORT_SCOREBOARD view |
