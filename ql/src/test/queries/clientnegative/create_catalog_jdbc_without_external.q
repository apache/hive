-- JDBC catalogs are external and must be created with the EXTERNAL keyword.
CREATE CATALOG jdbc_cat PROPERTIES('type'='jdbc', 'hive.sql.database.type'='MYSQL', 'hive.sql.jdbc.url'='jdbc:mysql://localhost:3306', 'hive.sql.jdbc.driver'='com.mysql.cj.jdbc.Driver');
