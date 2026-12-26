-- A scan's SearchArgument with a semijoin's runtime min/max must not serve a later query with the same filter
-- text: 4 fact files (keys 0-999, 1000-1999, ...), one task reading all of them, queries that differ only in the
-- dimension filter
set hive.vectorized.execution.enabled=true;
set hive.fetch.task.conversion=none;
set hive.auto.convert.join=false;
set hive.tez.dynamic.partition.pruning=true;
set hive.tez.dynamic.semijoin.reduction=true;
set hive.tez.bigtable.minsize.semijoin.reduction=1;
set hive.tez.min.bloom.filter.entries=1;
set hive.tez.bloom.filter.factor=1.0f;
set hive.stats.autogather=true;
set tez.grouping.split-count=1;

create table sj_dim (dk int, grp int) stored as orc;
insert into sj_dim select pos, cast(floor(pos / 100) as int) from (select posexplode(split(space(3999), ' ')) as (pos, val)) t;

create external table sj_parquet (k int, v string) stored as parquet;
insert into sj_parquet select pos, concat('v', pos) from (select posexplode(split(space(999), ' ')) as (pos, val)) t;
insert into sj_parquet select pos + 1000, concat('v', pos) from (select posexplode(split(space(999), ' ')) as (pos, val)) t;
insert into sj_parquet select pos + 2000, concat('v', pos) from (select posexplode(split(space(999), ' ')) as (pos, val)) t;
insert into sj_parquet select pos + 3000, concat('v', pos) from (select posexplode(split(space(999), ' ')) as (pos, val)) t;

create external table sj_orc (k int, v string) stored as orc;
insert into sj_orc select * from sj_parquet where k < 1000;
insert into sj_orc select * from sj_parquet where k >= 1000 and k < 2000;
insert into sj_orc select * from sj_parquet where k >= 2000 and k < 3000;
insert into sj_orc select * from sj_parquet where k >= 3000;

select count(*), sum(length(f.v)) from sj_parquet f join sj_dim d on f.k = d.dk where d.grp = 10;
select count(*), sum(length(f.v)) from sj_parquet f join sj_dim d on f.k = d.dk where d.grp in (19, 20);
select count(*), sum(length(f.v)) from sj_parquet f join sj_dim d on f.k = d.dk where d.grp = 30;

select count(*), sum(length(f.v)) from sj_orc f join sj_dim d on f.k = d.dk where d.grp = 10;
select count(*), sum(length(f.v)) from sj_orc f join sj_dim d on f.k = d.dk where d.grp in (19, 20);
select count(*), sum(length(f.v)) from sj_orc f join sj_dim d on f.k = d.dk where d.grp = 30;

drop table sj_parquet;
drop table sj_orc;
drop table sj_dim;
