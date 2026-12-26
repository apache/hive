CREATE EXTERNAL TABLE geometry_crs_projjson (id INT, geom GEOMETRY('projjson:crs_prop')) STORED BY ICEBERG tblproperties('format-version'='3');
