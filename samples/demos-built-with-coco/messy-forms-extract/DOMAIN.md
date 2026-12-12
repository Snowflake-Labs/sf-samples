# Domain: Warranty claim intake

**Bounded context:** Claim intake. Scanned paper warranty claims arrive as images; the intake desk needs them as rows (claim header + parts lines) and needs to know which values to trust without a human re-keying every form.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Intake form | One scanned warranty claim image (PNG) in the form inbox stage. |
| Form trait | What makes a form hard: ticked checkboxes, handwritten fields, a parts table with an empty cell. Every form here has all three. |
| Claim field | One header value on a form: claim_number, customer_name, purchase_date, product, issues, express_shipping, total. |
| Parts table | The parts-and-labor grid (part, qty, unit_price, line_total). Empty cells must stay empty. |
| Extraction | One AI_EXTRACT call over one intake form, returning claim fields, the parts table and confidence scores. |
| Confidence score | AI_EXTRACT's 0-1 certainty per claim field (aggregate for the parts table). |
| Answer key | The true values the generator wrote onto each form. |
| Field verdict | Plain-SQL comparison of an extracted value to the answer key (normalized, no model). |
| Review threshold | Score below which a field is routed to a human. |
| Review queue | Fields under the review threshold. |

## Entities, value objects, aggregates
- **IntakeForm** (entity, id FORM_ID) -> table `INTAKE_FORM`, files on stage `FORM_INBOX`.
- **AnswerKey** (value objects per field / parts cell) -> tables `ANSWER_KEY`, `PART_LINE_KEY`.
- **Extraction** (aggregate root: claim fields + parts table + scores for one form) -> table `EXTRACTION`.
- **ExtractedField** (value object) -> view `EXTRACTED_FIELD` (flattened response + score).
- **FieldVerdict** (value object) -> dynamic table `FIELD_VERDICT` (kept current from EXTRACTION + ANSWER_KEY).
- **Scoreboard** -> view `EXTRACTION_SCOREBOARD`; **PartsVerdict** -> view `PART_CELL_VERDICT`.

## Domain events
- `FormReceived` (file lands on FORM_INBOX, row in INTAKE_FORM)
- `FormExtracted` (row inserted into EXTRACTION)
- `FieldVerified` (FIELD_VERDICT refresh)
- `FieldRoutedToReview` (score < review threshold, computed in the app/queries)

## Mapping to Snowflake
| Domain | Snowflake object |
|---|---|
| Form inbox | Internal stage `COCO_DEMOS.MESSY_FORMS_EXTRACT.FORM_INBOX` (SNOWFLAKE_SSE, directory table) |
| Extraction | `AI_EXTRACT(file => TO_FILE(...), responseFormat => ..., scores => TRUE)` into `EXTRACTION` |
| Field verdicts | Dynamic table `FIELD_VERDICT` (TARGET_LAG 1 minute) |
| Scoreboard | View `EXTRACTION_SCOREBOARD` |
