--! qt:replace:/(\s+Statistics\: Num rows\: \d+ Data size\:\s+)\S+(\s+Basic stats\: \S+ Column stats\: \S+)/$1#Masked#$2/
-- SORT_QUERY_RESULTS

-- A predicate on a partition source column that has no Iceberg form (minute(ts) on a day(ts) partition) cannot prune
-- partitions: the scan still reads every partition, and its statistics and answers have to say so.

set hive.explain.user=false;
set hive.compute.query.using.stats=true;
set hive.fetch.task.conversion=more;

create external table ice_unconv (id int, ts timestamp, p string)
    partitioned by spec (day(ts), p)
stored by iceberg tblproperties ('format-version'='2');

insert into ice_unconv values
    (1, '2024-01-01 10:07:00', 'a'),
    (2, '2024-01-01 11:30:00', 'a'),
    (3, '2024-01-02 09:07:30', 'b'),
    (4, '2024-01-02 13:45:00', 'b'),
    (5, '2024-01-03 08:07:59', 'a'),
    (6, '2024-01-03 22:15:00', 'c');

-- no Iceberg form: the estimate is the whole table, not 1 row
explain
select count(*) from ice_unconv where minute(ts) = 7;

select count(*) from ice_unconv where minute(ts) = 7;

-- the same predicate through the fetch task: rows 1, 3 and 5 only
explain
select id, ts from ice_unconv where minute(ts) = 7;

select id, ts from ice_unconv where minute(ts) = 7;

-- an Iceberg form that prunes inclusively (day partitions also hold earlier hours): rows 4, 5 and 6 only
select id, ts from ice_unconv where ts > '2024-01-02 12:00:00';

-- no Iceberg form on an identity partition column, where Hive can evaluate the filter per partition: rows 1, 2 and 5
explain
select id from ice_unconv where upper(p) = 'A';

select id from ice_unconv where upper(p) = 'A';

select count(*) from ice_unconv where upper(p) = 'A';

-- a predicate with an Iceberg form is still estimated from the statistics of the partitions it prunes to
explain
select count(*) from ice_unconv where p = 'a';

select count(*) from ice_unconv where p = 'a';

-- a predicate on a non-partition column keeps the table estimate
explain
select count(*) from ice_unconv where id = 3;
