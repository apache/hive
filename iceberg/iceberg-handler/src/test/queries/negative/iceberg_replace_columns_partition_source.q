-- HIVE-30293: columns that an older partition spec partitions on cannot be replaced away while files of that spec are live
create external table ice_replace_src (id int, region string, ts timestamp)
  partitioned by spec (region)
  stored by iceberg stored as parquet
  tblproperties ('format-version'='2');

insert into ice_replace_src values (1, 'eu', '2026-01-01 10:00:00'), (2, 'us', '2026-01-02 10:00:00');

alter table ice_replace_src set partition spec (day(ts));
insert into ice_replace_src values (3, 'eu', '2026-01-03 10:00:00');

alter table ice_replace_src replace columns (id int, ts timestamp);
