-- HIVE-30348: a multi-column semijoin reduction adds "col BETWEEN DynamicValue(min) AND DynamicValue(max)" per key
-- to the Iceberg target scan's filter. Once the runtime values are known, a reader opened for a later data file
-- re-translates that filter, and a DATE / TIMESTAMP / DECIMAL bound used to fail the scan with ClassCastException.
-- This exercises two-key (the failing case) and single-key joins on TIMESTAMP, DATE and DECIMAL keys, with the
-- semijoin reduction on and off; both must return the same rows.
set hive.vectorized.execution.enabled=true;
set hive.fetch.task.conversion=none;
set hive.auto.convert.join=false;
set hive.tez.dynamic.partition.pruning=true;
set hive.tez.dynamic.semijoin.reduction=true;
set hive.tez.dynamic.semijoin.reduction.multicolumn=true;
set hive.tez.bigtable.minsize.semijoin.reduction=1;
set hive.tez.min.bloom.filter.entries=1;
set hive.tez.bloom.filter.factor=1.0f;
set hive.stats.autogather=true;
set hive.explain.user=false;
-- one task reads every data file, so the files after its first are opened once the values are known
set tez.grouping.split-count=1;

create table sj_gen (id int, ts timestamp, d date, amount decimal(10,2)) stored as orc;
insert into sj_gen select pos, cast(from_unixtime(1717200000 + pos * 60) as timestamp),
  date_add('2024-06-01', pos % 400), cast(pos / 4 as decimal(10,2))
  from (select posexplode(split(space(3999), ' ')) as (pos, val)) t;

create table sj_target (id int, ts timestamp, d date, amount decimal(10,2), v string)
  stored by iceberg stored as parquet tblproperties ('format-version'='2');
insert into sj_target select id, ts, d, amount, concat('v', id) from sj_gen where id < 1000;
insert into sj_target select id, ts, d, amount, concat('v', id) from sj_gen where id >= 1000 and id < 2000;
insert into sj_target select id, ts, d, amount, concat('v', id) from sj_gen where id >= 2000 and id < 3000;
insert into sj_target select id, ts, d, amount, concat('v', id) from sj_gen where id >= 3000;

create table sj_src (id int, ts timestamp, d date, amount decimal(10,2)) stored as orc;
insert into sj_src select id, ts, d, amount from sj_gen where id % 100 = 7;

analyze table sj_target compute statistics for columns;
analyze table sj_src compute statistics for columns;

-- Two-key joins: the second key's BETWEEN(DynamicValue, DynamicValue) is pushed to the Iceberg target scan.
-- TIMESTAMP key
explain select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.ts = s.ts;
select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.ts = s.ts;
-- DATE key
explain select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.d = s.d;
select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.d = s.d;
-- DECIMAL key
explain select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.amount = s.amount;
select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.amount = s.amount;

-- Single-key joins on the typed keys.
select count(*) from sj_target t join sj_src s on t.ts = s.ts;
select count(*) from sj_target t join sj_src s on t.d = s.d;
select count(*) from sj_target t join sj_src s on t.amount = s.amount;

-- Same joins with semijoin reduction off: must return identical rows.
set hive.tez.dynamic.semijoin.reduction=false;
select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.ts = s.ts;
select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.d = s.d;
select count(*), sum(length(t.v)) from sj_target t join sj_src s on t.id = s.id and t.amount = s.amount;
select count(*) from sj_target t join sj_src s on t.ts = s.ts;
select count(*) from sj_target t join sj_src s on t.d = s.d;
select count(*) from sj_target t join sj_src s on t.amount = s.amount;

drop table sj_target;
drop table sj_src;
drop table sj_gen;
