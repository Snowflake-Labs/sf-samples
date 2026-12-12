# Upload the scanned forms to the inbox stage and refresh its directory table
cd "$(dirname "$0")/.." && snow stage copy "forms/claim_*.png" @COCO_DEMOS.MESSY_FORMS_EXTRACT.FORM_INBOX --overwrite --auto-compress=false 2>/dev/null || \
  snow sql -q "PUT 'file://$(pwd)/forms/claim_*.png' @COCO_DEMOS.MESSY_FORMS_EXTRACT.FORM_INBOX AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
snow sql -q "ALTER STAGE COCO_DEMOS.MESSY_FORMS_EXTRACT.FORM_INBOX REFRESH"
