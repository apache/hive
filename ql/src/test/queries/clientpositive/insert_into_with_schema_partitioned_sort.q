-- HIVE-19255, HIVE-24100: ORDER BY, SORT BY and DISTRIBUTE BY refer to the select list as written, also when the
-- INSERT has a column list. Both statements failed with "Invalid table alias or column reference".
set hive.exec.dynamic.partition.mode=nonstrict;

-- HIVE-19255: dynamic partition target, DISTRIBUTE BY and SORT BY on column names
create table iwsp_source (col1 int, col2 int, col3 int);
insert into iwsp_source values (1, 10, 100), (2, 20, 200), (3, 30, 100);
create table iwsp_target (col1 int, col2 int) partitioned by (col3 int);

insert into table iwsp_target partition (col3) (col1, col2, col3)
select col1, col2, col3 from iwsp_source distribute by col1 sort by col1, col2;
select col1, col2, col3 from iwsp_target order by col1;

-- the same with the columns listed in another order than the table's
truncate table iwsp_target;
insert into table iwsp_target partition (col3) (col2, col1, col3)
select col2, col1, col3 from iwsp_source distribute by col1 sort by col1, col2;
select col1, col2, col3 from iwsp_target order by col1;

-- HIVE-24100: static partition target, join, GROUP BY and ORDER BY positions, with CBO off
set hive.cbo.enable=false;
create table iwsp_item (item_id string, stru_area_id string) partitioned by (pt_dt string);
create table iwsp_org (create_org_id string, promotion_id string) partitioned by (pt_dt string);
create table iwsp_stru (stru_id string, sup_stru string) partitioned by (pt_dt string);
insert into iwsp_stru partition (pt_dt = '2020-08-22') values ('s2', 'p'), ('s1', 'p'), ('s3', 'p');
insert into iwsp_org partition (pt_dt = '2020-08-22') values ('s1', 'a'), ('s2', 'a'), ('s3', 'a');

insert into table iwsp_item partition (pt_dt = '2020-08-22') (item_id, stru_area_id)
select '123' item_id, t.stru_id stru_area_id
from (select t0.stru_id stru_id, t0.stru_id stru_id_branch from iwsp_stru t0) t
inner join (select tt.create_org_id from iwsp_org tt) tiv on (t.stru_id_branch = tiv.create_org_id)
group by t.stru_id
order by 1, 2;
select item_id, stru_area_id from iwsp_item order by stru_area_id;
