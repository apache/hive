-- External catalogs must not specify a location.
CREATE EXTERNAL CATALOG hive_with_location LOCATION '/tmp/hive_with_location' PROPERTIES('type'='hive');
