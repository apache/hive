-- The filter Hive pushes to an Iceberg table prunes its data files; a virtual column cannot be evaluated there.
-- Each insert writes one file, and RECORDS_IN_Map_1 counts the rows of the files that were read.
set hive.fetch.task.conversion=none;
set hive.vectorized.execution.enabled=true;

create external table ice_vc (a int) stored by iceberg stored as parquet;
insert into ice_vc values (1), (2);
insert into ice_vc values (10), (11);
insert into ice_vc values (20), (21);

create external table ice_vc2 (a int, b int) stored by iceberg stored as parquet;
insert into ice_vc2 values (1, 1), (2, 2);
insert into ice_vc2 values (10, 10), (11, 11);
insert into ice_vc2 values (20, 20), (21, 21);

explain cbo select a from ice_vc where a = 1 or file__path is not null;

-- under OR on different columns, the comparison on a virtual column is replaced with TRUE in the pushed filter
explain select a from ice_vc2 where (a = 1 and partition__spec__id = 0) or b = 10;

-- Group the splits into one task, so the counters below do not depend on the slots available to the cluster
set tez.grouping.split-count=1;
set hive.exec.post.hooks=org.apache.hadoop.hive.ql.hooks.PostExecTezSummaryPrinter;

-- under OR: every row qualifies, so every file must be read
select a from ice_vc where a = 1 or file__path is not null order by a;
select a from ice_vc where a = 1 or partition__spec__id = 0 order by a;
select a from ice_vc where a = 1 or a = 10 or partition__spec__id = 0 order by a;
-- NOT of an AND, which Hive turns into an OR
select a from ice_vc where not (a < 10 and partition__spec__id = 1) order by a;

-- under OR whose virtual column branch holds for no row (SNAPSHOT__ID reads as NULL in a scan): every file is read,
-- and the residual filter keeps only row 1
select a from ice_vc where a = 1 or partition__spec__id = 1 order by a;
select a from ice_vc where a = 1 or snapshot__id is not null order by a;

-- under BETWEEN or IN: leaving out the column operand used to fail the query or push a malformed filter
select a from ice_vc where partition__spec__id between 0 and 1 order by a;
select a from ice_vc where partition__spec__id in (0, 1) order by a;

-- under AND: the rest still prunes
select a from ice_vc where a = 1 and file__path is not null order by a;
select a from ice_vc where a = 1 and snapshot__id is not null order by a;

-- under OR on different columns, an operand that reads a virtual column is replaced with TRUE, so the rest still
-- prunes: two of the three files are read
select a from ice_vc2 where (a = 1 and partition__spec__id = 0) or b = 10 order by a;
-- and the residual filter keeps only the rows that match: no row has spec id 1
select a from ice_vc2 where (a = 1 and partition__spec__id = 1) or b = 20 order by a;

set hive.exec.post.hooks=org.apache.hadoop.hive.ql.hooks.PostExecutePrinter;

-- Each insert writes one file, so a = 1 matches the whole first file and a metadata delete could drop it.
create table ice_vc_del (a int) stored by iceberg stored as parquet tblproperties ('format-version'='2');
insert into ice_vc_del values (1);
insert into ice_vc_del values (2);

-- under AND: no row has spec id 1, so both rows remain
delete from ice_vc_del where a = 1 and partition__spec__id = 1;
select a from ice_vc_del order by a;

-- under AND: no row has snapshot id 0, so both rows remain
delete from ice_vc_del where a = 1 and snapshot__id = 0;
select a from ice_vc_del order by a;

-- under OR: every row qualifies, so no row remains
delete from ice_vc_del where a = 1 or partition__spec__id = 0;
select a from ice_vc_del order by a;

create table ice_vc_cow (a int) stored by iceberg stored as parquet
  tblproperties ('format-version'='2', 'write.delete.mode'='copy-on-write');
insert into ice_vc_cow values (1);
insert into ice_vc_cow values (2);

-- copy-on-write, under AND: no row has spec id 1, so both rows remain
delete from ice_vc_cow where a = 1 and partition__spec__id = 1;
select a from ice_vc_cow order by a;

-- copy-on-write, under OR: every row qualifies, so no row remains
delete from ice_vc_cow where a = 1 or partition__spec__id = 0;
select a from ice_vc_cow order by a;

create table ice_vc_upd (a int, b string) stored by iceberg stored as parquet tblproperties ('format-version'='2');
insert into ice_vc_upd values (1, 'x');
insert into ice_vc_upd values (2, 'x');

-- under OR: every row qualifies, so both rows are updated
update ice_vc_upd set b = 'y' where a = 1 or partition__spec__id = 0;
select a, b from ice_vc_upd order by a;

-- under OR on different columns, the pushed filter is widened: only the matching row is updated
update ice_vc_upd set b = 'z' where (a = 1 and partition__spec__id = 0) or b = 'none';
select a, b from ice_vc_upd order by a;
