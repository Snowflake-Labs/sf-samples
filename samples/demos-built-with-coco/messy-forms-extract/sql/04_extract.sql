-- One INSERT...SELECT: AI_EXTRACT reads every scanned form into claim fields + parts table + scores (12 calls)
USE WAREHOUSE COCO_DEMOS_WH;
CREATE FUNCTION IF NOT EXISTS COCO_DEMOS.MESSY_FORMS_EXTRACT.CLAIM_RESPONSE_FORMAT()
RETURNS OBJECT AS
$$ {'schema': {'type': 'object', 'properties': {
  'claim_number': {'type': 'string', 'description': 'Claim no. printed top right'},
  'customer_name': {'type': 'string', 'description': 'Handwritten customer name'},
  'purchase_date': {'type': 'string', 'description': 'Purchase date as YYYY-MM-DD'},
  'product': {'type': 'string', 'description': 'The one ticked Product checkbox label'},
  'issues': {'type': 'string', 'description': 'Labels of all ticked Issue checkboxes, comma separated, in form order'},
  'express_shipping': {'type': 'string', 'description': 'yes if the Express return shipping box is ticked, else no'},
  'total': {'type': 'string', 'description': 'Handwritten Total amount, digits only like 123.45'},
  'parts': {'type': 'object', 'description': 'Parts and labor table', 'column_ordering': ['part', 'qty', 'unit_price', 'line_total'],
    'properties': {'part': {'type': 'array', 'description': 'Part'}, 'qty': {'type': 'array', 'description': 'Qty'},
      'unit_price': {'type': 'array', 'description': 'Unit price (empty string if the cell is blank)'},
      'line_total': {'type': 'array', 'description': 'Line total'}}}}}}::OBJECT $$;

INSERT INTO COCO_DEMOS.MESSY_FORMS_EXTRACT.EXTRACTION (FORM_ID, RESULT)
SELECT f.FORM_ID,
       AI_EXTRACT(file => TO_FILE('@COCO_DEMOS.MESSY_FORMS_EXTRACT.FORM_INBOX', f.FILE_NAME),
                  responseFormat => COCO_DEMOS.MESSY_FORMS_EXTRACT.CLAIM_RESPONSE_FORMAT(),
                  scores => TRUE)
FROM COCO_DEMOS.MESSY_FORMS_EXTRACT.INTAKE_FORM f
WHERE f.FORM_ID NOT IN (SELECT FORM_ID FROM COCO_DEMOS.MESSY_FORMS_EXTRACT.EXTRACTION);
