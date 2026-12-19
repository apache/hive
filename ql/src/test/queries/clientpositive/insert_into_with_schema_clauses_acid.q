-- HIVE-19255: INSERT column lists with a sort on ACID, bucketed and dynamically partitioned targets.
set hive.support.concurrency=true;
set hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;
set hive.exec.dynamic.partition.mode=nonstrict;

create table iwca_src (a int, b string);
insert into iwca_src values (1, 'one'), (2, 'two'), (3, 'three');

-- full ACID target; the two largest b are 'two' and 'three'
create table iwca_acid (s string, n int, extra string) clustered by (n) into 2 buckets stored as orc
  tblproperties ('transactional'='true');
insert into iwca_acid (n, s) select a, b from iwca_src order by b desc limit 2;
select s, n, extra from iwca_acid order by n;

-- bucketed and sorted target
create table iwca_bucketed (s string, n int) clustered by (n) sorted by (n) into 2 buckets;
insert into iwca_bucketed (n, s) select a, b from iwca_src sort by a desc;
select s, n from iwca_bucketed order by n;

-- dynamic partitions with the sorted dynamic partition optimization
set hive.optimize.sort.dynamic.partition.threshold=1;
create table iwca_part (s string, n int) partitioned by (p string);
insert into iwca_part partition (p) (n, p, s) select a, b, b from iwca_src distribute by a sort by a;
select s, n, p from iwca_part order by n;
