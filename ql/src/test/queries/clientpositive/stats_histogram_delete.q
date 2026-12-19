set hive.support.concurrency=true;
set hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;

set metastore.stats.fetch.kll=true;
set hive.stats.kll.enable=true;

drop table if exists tbl_stats_hist_del;
create table tbl_stats_hist_del (a int)
stored as ORC tblproperties('transactional'='true');
insert into tbl_stats_hist_del values (1), (2), (3), (4);

analyze table tbl_stats_hist_del compute statistics for columns;
desc formatted tbl_stats_hist_del a;

delete from tbl_stats_hist_del where a < 2;
desc formatted tbl_stats_hist_del a;

explain cbo joincost select * from tbl_stats_hist_del where a < 10;
