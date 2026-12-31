-- Only native catalogs may specify a location.
CREATE CATALOG hive_with_location LOCATION '/tmp/hive_with_location' PROPERTIES('type'='hive');
