-- MVs are stored by iceberg v3 and have aggregate. Source tables are native ACID tables.
-- mat1 is rebuilt after inserts into the source tables: insert-only incremental rebuild.
-- mat2 is rebuilt after inserts and deletes in the source tables: insert-delete incremental rebuild.
-- SORT_QUERY_RESULTS

set hive.explain.user=false;
set hive.support.concurrency=true;
set hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;
set hive.materializedview.rebuild.incremental.factor=0.01;

drop materialized view if exists mat1;
drop materialized view if exists mat2;
drop table if exists t1;
drop table if exists t2;

create table t1 (a int, b string, c int) stored as orc tblproperties ('transactional'='true');
create table t2 (d int, e string, f int) stored as orc tblproperties ('transactional'='true');

insert into t1 values (1, 'one', 50), (2, 'two', 51), (3, 'three', 52), (4, 'four', 53), (5, 'five', 54);
insert into t2 values (1, 'x', 10), (2, 'x', 20), (2, 'y', 21), (4, 'x', 40), (4, 'y', 41), (5, 'x', 50);

create materialized view mat1 stored by iceberg stored as orc tblproperties ('format-version'='3') as
select t1.b, sum(t2.f), count(*)
from t1 join t2 on t1.a = t2.d
where t1.c > 50
group by t1.b;

create materialized view mat2 stored by iceberg stored as orc tblproperties ('format-version'='3') as
select t1.b, sum(t2.f), count(*)
from t1 join t2 on t1.a = t2.d
where t1.c > 50
group by t1.b;

-- all rows of the MVs are in one data file
select * from mat1;
select count(*) from default.mat1.data_files;
select count(*) from default.mat2.data_files;

-- several reducers: the deleted records of a data file must reach the same writer
set mapred.reduce.tasks=5;

-- insert some records into the source tables:
-- group two, four and five are updated and group six is new
insert into t1 values (6, 'six', 55);
insert into t2 values (2, 'z', 22), (4, 'z', 42), (5, 'z', 52), (6, 'x', 60);

explain
alter materialized view mat1 rebuild;

alter materialized view mat1 rebuild;

select * from mat1;

-- The old versions of the updated rows (two, four and five) are deleted from the same data file. The delete branch is
-- distributed by FILE__PATH, so one writer writes one DV for that data file. If multiple writers wrote a DV for the
-- same data file, Iceberg would merge them at commit into a new merged-dvs-*.puffin file. Because the DV count alone
-- would still be one, we must also verify the DV is not a merged one.
select count(*), count(distinct referenced_data_file) from default.mat1.delete_files;
select file_format, record_count, file_path like '%/merged-dvs-%' from default.mat1.delete_files;

-- delete some records from the source tables:
-- since the creation of mat2 group two and five are updated, group four becomes empty and group six is new
delete from t1 where a = 4;
delete from t2 where d = 2 and e = 'y';

explain
alter materialized view mat2 rebuild;

alter materialized view mat2 rebuild;

select * from mat2;

-- The old versions of the updated rows (two and five) and the row of the emptied group (four) are deleted from the
-- same data file. They are deleted by a single delete branch distributed by FILE__PATH, so one writer writes one DV for
-- that data file. As above, we must also verify the DV is not a merged one.
select count(*), count(distinct referenced_data_file) from default.mat2.delete_files;
select file_format, record_count, file_path like '%/merged-dvs-%' from default.mat2.delete_files;
