CREATE EXTERNAL TABLE geometry_change_column_orc (id INT, placeholder UNKNOWN) STORED BY ICEBERG STORED AS ORC
tblproperties('format-version'='3');

ALTER TABLE geometry_change_column_orc CHANGE COLUMN placeholder placeholder GEOMETRY;
