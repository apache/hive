CREATE EXTERNAL TABLE geometry_insert_binary (id INT, geom GEOMETRY('EPSG:3857')) STORED BY ICEBERG tblproperties('format-version'='3');

INSERT INTO geometry_insert_binary SELECT 1, unhex('0101000000000000000000F03F0000000000000040');
