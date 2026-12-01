-- a delete leaves the column statistics stored before it as bounds of what is left: the planner
-- estimates from them, while what answers a query from statistics still declines them
--! qt:replace:/DeleteMetadataSpec(\S*)/#Masked#/
set hive.explain.user=false;
-- a fetch task prints no statistics, and it is the statistics this is about
set hive.fetch.task.conversion=none;
set hive.stats.autogather=true;
set hive.compute.query.using.stats=true;
-- the statistics Iceberg keeps itself: the metastore's are another path
set hive.iceberg.stats.source=iceberg;
set hive.iceberg.stats.collect.partlevel=false;

create external table ice_del_bounds (id bigint, q int)
stored by iceberg tblproperties ('format-version'='2', 'write.delete.mode'='merge-on-read');

insert into ice_del_bounds values (1, 10), (2, 20), (3, 30), (4, 40);
analyze table ice_del_bounds compute statistics for columns;

explain select q from ice_del_bounds where q > 15;

-- the row holding the largest q goes
delete from ice_del_bounds where q = 40;

-- still estimated from what was stored
explain select q from ice_del_bounds where q > 15;

-- but not answered from it: the stored max is 40, the table's is 30
explain select max(q) from ice_del_bounds;
select max(q) from ice_del_bounds;

-- nor reported as describing the table
describe formatted ice_del_bounds q;

-- a write that adds rows leaves them describing nothing
insert into ice_del_bounds values (5, 50);

explain select q from ice_del_bounds where q > 15;

drop table ice_del_bounds;

-- a delete that drops whole data files writes no delete files: the row count stays exact, and only
-- the column statistics' own check keeps max() from the stored 40
create external table ice_del_files (id bigint, q int)
stored by iceberg tblproperties ('format-version'='2', 'write.delete.mode'='merge-on-read');

insert into ice_del_files values (1, 10), (2, 20), (3, 30);
insert into ice_del_files values (4, 40);
analyze table ice_del_files compute statistics for columns;

-- the second file holds q = 40 alone, so the delete removes it from the metadata
explain delete from ice_del_files where q = 40;
delete from ice_del_files where q = 40;

explain select q from ice_del_files where q > 15;
explain select max(q) from ice_del_files;
select max(q) from ice_del_files;

drop table ice_del_files;

-- one more delete on a V3 table, whose deletes are deletion vectors: the same commit operation
create external table ice_del_bounds_v3 (id bigint, q int)
stored by iceberg tblproperties ('format-version'='3', 'write.delete.mode'='merge-on-read');

insert into ice_del_bounds_v3 values (1, 10), (2, 20), (3, 30), (4, 40);
analyze table ice_del_bounds_v3 compute statistics for columns;
delete from ice_del_bounds_v3 where q = 40;

explain select q from ice_del_bounds_v3 where q > 15;
select max(q) from ice_del_bounds_v3;

drop table ice_del_bounds_v3;
