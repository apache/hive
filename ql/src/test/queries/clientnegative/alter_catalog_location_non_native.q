-- Non-native catalogs do not support a location, even when setting an empty value.
CREATE CATALOG hive_cat PROPERTIES('type'='hive');
ALTER CATALOG hive_cat SET LOCATION '';
