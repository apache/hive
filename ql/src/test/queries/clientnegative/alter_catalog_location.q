-- Catalog location is immutable and cannot be altered.
CREATE CATALOG test_cat LOCATION '/tmp/test_cat';
ALTER CATALOG test_cat SET LOCATION '/tmp/test_cat_new';
