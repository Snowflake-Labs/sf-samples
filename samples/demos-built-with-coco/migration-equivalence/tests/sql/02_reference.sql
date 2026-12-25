-- every reference query must run and return rows; returns 0 rows when correct
SELECT 'reference_check_missing' WHERE (SELECT COUNT(*) FROM REFERENCE_CHECK WHERE ref_rows > 0) <> 12;
