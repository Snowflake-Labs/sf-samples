SELECT IFF(COUNT_IF(years_protection_needed <> data_shelf_life_years + migration_years)=0,'PASS','FAIL') FROM COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.MIGRATION_BACKLOG;
