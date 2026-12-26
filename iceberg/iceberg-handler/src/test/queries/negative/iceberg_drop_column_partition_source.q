-- HIVE-30293: a column that an older partition spec partitions on cannot be dropped while files of that spec are live
create external table ice_drop_src (id int, region string, ts timestamp)
  partitioned by spec (region)
  stored by iceberg stored as parquet
  tblproperties ('format-version'='2');

insert into ice_drop_src values (1, 'eu', '2026-01-01 10:00:00'), (2, 'us', '2026-01-02 10:00:00');

alter table ice_drop_src set partition spec (day(ts));
insert into ice_drop_src values (3, 'eu', '2026-01-03 10:00:00');

alter table ice_drop_src drop column region;
