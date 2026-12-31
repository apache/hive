-- A V2 table's merge-on-read deletes are distributed by partition, so one task writes the deletes of a partition.
-- Where the deleted records come, in the same task, from a scan of the table (a DELETE, an UPDATE, a MERGE that
-- broadcasts its source), that scan's tasks write them instead: no Reducer writes them.
--! qt:replace:/(\s+Statistics: Num rows: \d+ Data size:).*/$1 #Masked#/
set hive.explain.user=false;
set hive.fetch.task.conversion=none;
set hive.tez.dynamic.semijoin.reduction=false;

create table ice_v2 (id int, v string, p int) partitioned by spec (p) stored by iceberg stored as parquet
  tblproperties ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read',
  'write.merge.mode'='merge-on-read');
insert into ice_v2 select pos, concat('v', pos), pos % 4
  from (select posexplode(split(space(399), ' ')) as (pos, val)) t;
insert into ice_v2 select pos + 400, concat('v', pos + 400), pos % 4
  from (select posexplode(split(space(399), ' ')) as (pos, val)) t;

create table keys7 (id int) stored by iceberg stored as parquet;
insert into keys7 select pos * 7 from (select posexplode(split(space(29), ' ')) as (pos, val)) t;
create table keys11 (id int) stored by iceberg stored as parquet;
insert into keys11 select pos * 11 + 3 from (select posexplode(split(space(29), ' ')) as (pos, val)) t;
create table keys13 (id int) stored by iceberg stored as parquet;
insert into keys13 select pos * 13 + 5 from (select posexplode(split(space(29), ' ')) as (pos, val)) t;

analyze table ice_v2 compute statistics for columns;
analyze table keys7 compute statistics for columns;
analyze table keys11 compute statistics for columns;
analyze table keys13 compute statistics for columns;

-- DELETE: the scan's tasks write the deletes
explain delete from ice_v2 where id % 10 = 1;
delete from ice_v2 where id % 10 = 1;

-- UPDATE: its delete branch too
explain update ice_v2 set v = 'u' where id % 10 = 2;
update ice_v2 set v = 'u' where id % 10 = 2;

-- MERGE that broadcasts its source: the target's scan tasks write the deletes
set hive.auto.convert.join=true;
explain merge into ice_v2 t using keys7 s on t.id = s.id when matched then delete;
merge into ice_v2 t using keys7 s on t.id = s.id when matched then delete;

-- MERGE through a shuffle join: distributed by partition
set hive.auto.convert.join=false;
explain merge into ice_v2 t using keys11 s on t.id = s.id when matched then delete;
merge into ice_v2 t using keys11 s on t.id = s.id when matched then delete;

-- DELETE through a shuffle join: distributed by partition
explain delete from ice_v2 where id in (select id from keys11);

-- write.delete.distribution-mode=hash: distributed everywhere
alter table ice_v2 set tblproperties ('write.delete.distribution-mode'='hash');
explain delete from ice_v2 where id % 10 = 3;
delete from ice_v2 where id % 10 = 3;

-- write.delete.distribution-mode=none: never distributed
alter table ice_v2 set tblproperties ('write.delete.distribution-mode'='none');
explain merge into ice_v2 t using keys13 s on t.id = s.id when matched then delete;
merge into ice_v2 t using keys13 s on t.id = s.id when matched then delete;
explain delete from ice_v2 where id % 10 = 4;

-- unset: the scan's tasks write a DELETE's records, the plan of none
alter table ice_v2 unset tblproperties if exists ('write.delete.distribution-mode');
explain delete from ice_v2 where id % 10 = 4;

-- the rows left, and the same rows computed from the generator
select count(*), sum(id), sum(if(v = 'u', 1, 0)) from ice_v2;
select count(*), sum(pos), sum(if(pos % 10 = 2, 1, 0))
  from (select posexplode(split(space(799), ' ')) as (pos, val)) t
  where pos % 10 not in (1, 3)
    and not (pos % 7 = 0 and pos <= 203)
    and not (pos >= 3 and (pos - 3) % 11 = 0 and pos <= 322)
    and not (pos >= 5 and (pos - 5) % 13 = 0 and pos <= 382);

-- MERGE that broadcasts the target: the records come from the source's scan tasks, distributed by partition
create table ice_small (id int, v string, p int) partitioned by spec (p) stored by iceberg stored as parquet
  tblproperties ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read',
  'write.merge.mode'='merge-on-read');
insert into ice_small select pos, concat('s', pos), pos % 4
  from (select posexplode(split(space(7), ' ')) as (pos, val)) t;
analyze table ice_small compute statistics for columns;
set hive.auto.convert.join=true;
explain merge into ice_small t using ice_v2 s on t.id = s.id
  when matched then delete when not matched and s.id < 12 then insert values (s.id, s.v, s.p);
merge into ice_small t using ice_v2 s on t.id = s.id
  when matched then delete when not matched and s.id < 12 then insert values (s.id, s.v, s.p);
select id, v, p from ice_small order by id;

-- V3: distributed by data file (one DV per data file)
create table ice_v3 (id int, v string, p int) partitioned by spec (p) stored by iceberg stored as parquet
  tblproperties ('format-version'='3', 'write.delete.mode'='merge-on-read');
insert into ice_v3 select pos, concat('v', pos), pos % 4
  from (select posexplode(split(space(99), ' ')) as (pos, val)) t;
explain delete from ice_v3 where id % 10 = 1;
delete from ice_v3 where id % 10 = 1;
select count(*), sum(id) from ice_v3;

drop table ice_v2;
drop table ice_v3;
drop table ice_small;
drop table keys7;
drop table keys11;
drop table keys13;
