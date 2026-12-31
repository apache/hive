-- A multi-column semijoin adds BETWEEN DynamicValue(min) AND DynamicValue(max) per key to the target scan's filter.
-- A reader that is opened once the values are known must translate them like constants, whatever the type of the key.
set hive.vectorized.execution.enabled=true;
set hive.fetch.task.conversion=none;
set hive.explain.user=false;
set hive.auto.convert.join=false;
set hive.tez.dynamic.partition.pruning=true;
set hive.tez.dynamic.semijoin.reduction=true;
set hive.tez.dynamic.semijoin.reduction.multicolumn=true;
set hive.tez.bigtable.minsize.semijoin.reduction=1;
set hive.tez.min.bloom.filter.entries=1;
set hive.tez.bloom.filter.factor=1.0f;
set hive.stats.autogather=true;
-- one task reads every data file, so the files after its first are opened once the values are known
set tez.grouping.split-count=1;

create table sj_gen (id int, ts timestamp, tz timestamp with local time zone, d date, amount decimal(10,2));
insert into sj_gen select pos, cast(from_unixtime(1717200000 + pos * 60) as timestamp),
  cast(from_unixtime(1717200000 + pos * 60) as timestamp with local time zone),
  date_add('2024-06-01', pos % 400), cast(pos / 4 as decimal(10,2))
  from (select posexplode(split(space(3999), ' ')) as (pos, val)) t;

create table sj_target (id int, ts timestamp, tz timestamp with local time zone, d date, amount decimal(10,2))
  stored by iceberg stored as parquet tblproperties ('format-version'='2');
insert into sj_target select * from sj_gen where id < 1000;
insert into sj_target select * from sj_gen where id >= 1000 and id < 2000;
insert into sj_target select * from sj_gen where id >= 2000 and id < 3000;
insert into sj_target select * from sj_gen where id >= 3000;

create table sj_src as select * from sj_gen where id % 100 = 7;

analyze table sj_target compute statistics for columns;
analyze table sj_src compute statistics for columns;

explain select count(*), sum(t.id) from sj_target t join sj_src s
  on t.ts = s.ts and t.tz = s.tz and t.d = s.d and t.amount = s.amount;

select count(*), sum(t.id) from sj_target t join sj_src s
  on t.ts = s.ts and t.tz = s.tz and t.d = s.d and t.amount = s.amount;

-- the same rows without the semijoin
set hive.tez.dynamic.semijoin.reduction=false;
select count(*), sum(t.id) from sj_target t join sj_src s
  on t.ts = s.ts and t.tz = s.tz and t.d = s.d and t.amount = s.amount;

drop table sj_target;
drop table sj_src;
drop table sj_gen;
