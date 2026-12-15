-- HIVE-29625: an NDV of 0 aggregated from only some of the scanned partitions is not a verified zero.
-- Partition ds=1 has column stats for a (all NULL); ds=2 has values in a but no column stats,
-- so filters on a over both partitions must not be estimated as matching nothing.

create table p (k string, v string, a string) partitioned by (ds string);
load data local inpath '../../data/files/kv1.txt' into table p partition (ds='1');
load data local inpath '../../data/files/dynpart_test.txt' into table p partition (ds='2');
analyze table p partition (ds) compute statistics;
alter table p partition (ds='1') update statistics for column a set ('numDVs'='0', 'numNulls'='500', 'avgColLen'='0', 'maxColLen'='0');

explain select count(a) from p where a = '-11.32';
explain select count(a) from p where a in ('-11.32', '3952.8');
explain select count(a) from p where ds = '1' and a = '-11.32';
select count(a) from p where a = '-11.32';
select count(a) from p where a in ('-11.32', '3952.8');
