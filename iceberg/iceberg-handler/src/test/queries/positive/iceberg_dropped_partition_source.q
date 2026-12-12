-- SORT_QUERY_RESULTS
-- HIVE-30293: a column that is the source of a partition field of an old partition spec was dropped; the table
-- stays readable and the files of such a spec are treated as one partition that has no value.
-- Dropping the column is refused while files of that spec are live (see the negative tests), so the table is brought
-- into that state by tagging the data, truncating it, dropping the column and bringing the tagged files back.
set hive.explain.user=false;
set hive.cli.print.header=true;

create external table ice_dropped_src (id int, region string, ts timestamp)
  partitioned by spec (region)
  stored by iceberg stored as parquet
  tblproperties ('format-version'='2');

-- spec 0: identity(region)
insert into ice_dropped_src values (1, 'eu', '2026-01-01 10:00:00'), (2, 'us', '2026-01-02 10:00:00');

-- spec 1: bucket(2, region), the old files keep the bucket number, which is not the value that is listed for it
alter table ice_dropped_src set partition spec (bucket(2, region));
insert into ice_dropped_src values (3, 'asia', '2026-01-03 10:00:00'), (4, 'eu', '2026-01-04 10:00:00');

-- spec 2 (current): day(ts)
alter table ice_dropped_src set partition spec (day(ts));
insert into ice_dropped_src values (5, 'eu', '2026-01-05 10:00:00'), (6, 'us', '2026-01-06 10:00:00');

alter table ice_dropped_src create tag both_specs;
truncate table ice_dropped_src;
alter table ice_dropped_src drop column region;
alter table ice_dropped_src execute set_current_snapshot('both_specs');

describe ice_dropped_src;
select * from ice_dropped_src order by id;
select count(*) from ice_dropped_src;

-- the files of spec 0 and spec 1 make up one partition that has no value
show partitions ice_dropped_src;
select `partition`, spec_id, record_count, file_count from default.ice_dropped_src.partitions;

-- a filter on the source of the current spec
select * from ice_dropped_src where ts >= '2026-01-05 00:00:00' order by id;
select * from ice_dropped_src where ts < '2026-01-03 00:00:00' order by id;
select count(*) from ice_dropped_src where ts = '2026-01-04 10:00:00';

-- the partitions of the current spec are pruned by ts, the scan is estimated at their 2 rows
explain select count(*) from ice_dropped_src where ts >= '2026-01-05 00:00:00';
-- nothing is pruned, the partition that has no value finds its statistics: 4 + 1 + 1 rows
explain select count(*) from ice_dropped_src where id = 3;

-- a filter on a column that no spec partitions on
select * from ice_dropped_src where id = 3;
select id from ice_dropped_src where id in (1, 4, 6) order by id;

-- the partition of a row, as the table reports it
set hive.vectorized.execution.enabled=false;
select id, partition__spec__id, partition__name from ice_dropped_src order by id;

drop table ice_dropped_src;
