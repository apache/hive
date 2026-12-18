--! qt:replace:/Num rows\: \d+ Data size\: \d+/Num rows: #Masked# Data size: #Masked#/
-- HIVE-30293: column statistics kept per partition, stored before the source of a partition field of an old spec
-- was dropped.
-- The entry of the partition that has no value described only the rows whose region was null, but once the column is
-- dropped that name is shared by every partition of the old spec, so it must not answer for all of them.
set hive.explain.user=false;
set hive.fetch.task.conversion=none;
set hive.compute.query.using.stats=true;
set hive.iceberg.stats.collect.partlevel=true;

create external table ice_dropped_colstats (id int, p string, q string, region string)
  partitioned by spec (p, region)
  stored by iceberg stored as parquet
  tblproperties ('format-version'='2');

insert into ice_dropped_colstats values
  (1, 'a', 'x', 'eu'), (2, 'a', 'x', 'us'), (3, 'a', 'x', null), (4, 'a', 'x', 'eu');

alter table ice_dropped_colstats set partition spec (p, q);
insert into ice_dropped_colstats values (10, 'a', 'x', 'eu');

analyze table ice_dropped_colstats compute statistics for columns;

alter table ice_dropped_colstats create tag colstats_tag;
truncate table ice_dropped_colstats;
alter table ice_dropped_colstats drop column region;
alter table ice_dropped_colstats execute set_current_snapshot('colstats_tag');

-- the stored entry named p=a/region=__HIVE_DEFAULT_PARTITION__ holds id 3 only, so it must not be used for the
-- partition that has no value: the column statistics of the scan are not complete, and the answer is 1 and 10
explain select id from ice_dropped_colstats where p = 'a';
select min(id), max(id) from ice_dropped_colstats where p = 'a';

-- an ANALYZE in this state carries over what still describes its partition and measures the rest from the rows
analyze table ice_dropped_colstats compute statistics for columns;
select min(id), max(id) from ice_dropped_colstats where p = 'a';

set hive.compute.query.using.stats=false;
select min(id), max(id) from ice_dropped_colstats where p = 'a';

drop table ice_dropped_colstats;
