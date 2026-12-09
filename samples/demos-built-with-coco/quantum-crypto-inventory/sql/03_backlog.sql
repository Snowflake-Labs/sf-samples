USE WAREHOUSE COCO_DEMOS_WH;
-- Mosca's inequality: data is exposed if shelf life + migration time > years until a cryptographically relevant quantum computer.
CREATE DYNAMIC TABLE IF NOT EXISTS COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.MIGRATION_BACKLOG
  TARGET_LAG='1 hour' WAREHOUSE=COCO_DEMOS_WH REFRESH_MODE=INCREMENTAL
AS SELECT f.finding_id, f.system_name, f.source_path, f.snippet, f.data_class,
          f.data_shelf_life_years, f.migration_years, l.predicted_family,
          l.predicted_family IN ('RSA','ECC') AS quantum_vulnerable,
          f.data_shelf_life_years + f.migration_years AS years_protection_needed
   FROM COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.CRYPTO_FINDING f JOIN COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.ALGORITHM_LABEL l ON l.finding_id = f.finding_id;
CREATE FUNCTION IF NOT EXISTS COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.EXPOSED_COUNT(years_to_quantum INT)
RETURNS INT AS $$
  SELECT COUNT(*) FROM COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.MIGRATION_BACKLOG
  WHERE quantum_vulnerable AND years_protection_needed > years_to_quantum
$$;
