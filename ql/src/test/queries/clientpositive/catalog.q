set hive.mapred.mode=nonstrict;
set hive.support.concurrency = true;
--! qt:replace:/\d{4}-\d{2}-\d{2}.*/#Masked#/

dfs -mkdir -p hdfs:///tmp/test_cat;

-- SORT_QUERY_RESULTS
SHOW CATALOGS;

-- CREATE with comment
CREATE CATALOG test_cat LOCATION 'hdfs:///tmp/test_cat' COMMENT 'Hive test catalog';

-- DESCRIBE
DESC CATALOG test_cat;

-- CREATE INE already exists
CREATE CATALOG IF NOT EXISTS test_cat LOCATION 'hdfs:///tmp/test_cat';

-- CREATE INE ignores an incompatible definition if the catalog already exists
CREATE EXTERNAL CATALOG IF NOT EXISTS test_cat PROPERTIES('type'='hive');
SHOW CATALOGS;

-- DROP
DROP CATALOG test_cat;
SHOW CATALOGS;

-- CREATE INE doesn't exist
CREATE CATALOG IF NOT EXISTS test_cat LOCATION 'hdfs:///tmp/test_cat' COMMENT 'Hive test catalog' PROPERTIES('type'='hive');
SHOW CATALOGS;

-- DROP IE exists
DROP CATALOG IF EXISTS test_cat;
SHOW CATALOGS;

-- DROP IE doesn't exist
DROP CATALOG IF EXISTS test_cat;

-- CREATE external catalogs without location
CREATE EXTERNAL CATALOG hive_cat PROPERTIES('type'='hive');
CREATE EXTERNAL CATALOG jdbc_cat PROPERTIES('type'='jdbc', 'hive.sql.database.type'='MYSQL', 'hive.sql.jdbc.url'='jdbc:mysql://localhost:3306', 'hive.sql.jdbc.driver'='com.mysql.cj.jdbc.Driver');
SHOW CATALOGS;
DESC CATALOG EXTENDED hive_cat;

-- DROP external catalogs
DROP CATALOG hive_cat;
DROP CATALOG jdbc_cat;

-- SHOW
CREATE CATALOG test_cat LOCATION 'hdfs:///tmp/test_cat' COMMENT 'Hive test catalog' PROPERTIES('type'='hive');
SHOW CATALOGS;

-- SHOW pattern
SHOW CATALOGS LIKE 'test%';

-- SHOW pattern
SHOW CATALOGS LIKE 'test_';

-- SHOW pattern
SHOW CATALOGS LIKE 'test__';

DESC CATALOG EXTENDED test_cat;

-- ALTER PROPERTIES.
-- TODO catalog. Check the catalog's properties after we implement 'desc formatted' or 'show create catalog'.
ALTER CATALOG test_cat SET PROPERTIES ('key2'='value2');

-- DROP catalog at the end
DROP CATALOG test_cat;
