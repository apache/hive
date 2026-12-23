set hive.cbo.enable=false;

-- Create an Iceberg table in a newly created local Hive catalog.
CREATE CATALOG local_ice_cat LOCATION '/tmp/local_ice_cat';
CREATE DATABASE local_ice_cat.iceberg_db;
CREATE TABLE local_ice_cat.iceberg_db.test (id int) STORED BY iceberg STORED AS parquet
TBLPROPERTIES ('format-version'='2');
INSERT INTO local_ice_cat.iceberg_db.test VALUES (1);

-- Create a same-named table in the default Hive catalog to verify catalog isolation.
CREATE DATABASE hive.iceberg_db;
CREATE TABLE hive.iceberg_db.test (id int) STORED BY iceberg STORED AS parquet
TBLPROPERTIES ('format-version'='2');
INSERT INTO hive.iceberg_db.test VALUES (2);

-- Four-part catalog.db.table.metadata queries for both local and default Hive catalogs.
SELECT record_count FROM local_ice_cat.iceberg_db.test.FILES;
SELECT record_count FROM hive.iceberg_db.test.FILES;

-- Same-named tables from different catalogs must not be conflated in a join.
SELECT l.id, h.id
FROM local_ice_cat.iceberg_db.test l JOIN hive.iceberg_db.test h ON l.id + 1 = h.id;

-- Local catalog Iceberg DDL and branch references.
ALTER TABLE local_ice_cat.iceberg_db.test SET TBLPROPERTIES ('note'='local');
ALTER TABLE local_ice_cat.iceberg_db.test CREATE BRANCH branch_x;
SELECT * FROM local_ice_cat.iceberg_db.test.branch_branch_x ORDER BY id;

-- Three-part metadata table references use the current catalog.
SET CATALOG local_ice_cat;
SELECT id FROM iceberg_db.test;
SELECT record_count FROM iceberg_db.test.FILES;
-- Explicit four-part references still target the requested catalog from another current catalog.
SELECT id FROM hive.iceberg_db.test;
SELECT record_count FROM hive.iceberg_db.test.FILES;
SET CATALOG hive;

DROP TABLE local_ice_cat.iceberg_db.test;
DROP TABLE hive.iceberg_db.test;
DROP DATABASE local_ice_cat.iceberg_db;
DROP DATABASE hive.iceberg_db;
DROP CATALOG local_ice_cat;
