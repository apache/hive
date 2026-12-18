-- HIVE-30293: a format version 1 table keeps a removed partition field in the current spec as a void field,
-- which still refers to its source column, so the column cannot be dropped
create external table ice_drop_void_src (id int, region string, p string)
  partitioned by spec (region)
  stored by iceberg
  tblproperties ('format-version'='1');

alter table ice_drop_void_src set partition spec (p);

alter table ice_drop_void_src drop column region;
