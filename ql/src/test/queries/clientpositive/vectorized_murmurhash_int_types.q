-- The TPC-H sf0.001 lineitem and partsupp files are loaded into a database of the test instead of
-- using the tpch_0_001 dataset: the test framework keeps the tpch_0_001 tables registered but
-- deletes their data after each test, so two qfiles reading tpch_0_001 in the same JVM break each other.
create database murmurhash_int_types;
use murmurhash_int_types;

create table lineitem (l_orderkey int, l_partkey int, l_suppkey int, l_linenumber int, l_quantity double,
    l_extendedprice double, l_discount double, l_tax double, l_returnflag string, l_linestatus string,
    l_shipdate string, l_commitdate string, l_receiptdate string, l_shipinstruct string, l_shipmode string,
    l_comment string)
row format delimited fields terminated by '|';
load data local inpath '../../data/files/tpch/sf0_001/lineitem.tbl.bz2' overwrite into table lineitem;

create table partsupp (ps_partkey int, ps_suppkey int, ps_availqty int, ps_supplycost decimal, ps_comment varchar(199))
row format delimited fields terminated by '|';
load data local inpath '../../data/files/tpch/sf0_001/partsupp.tbl.bz2' overwrite into table partsupp;

-- HIVE-30347: the vectorized murmur_hash(a, b) must hash every INT-family argument with the same
-- width as the row mode implementation (boolean/tinyint: unhashed, smallint: 2 bytes, int: 4 bytes,
-- bigint: 8 bytes). Otherwise a multi-column semijoin reducer, which builds its bloom filter with
-- hash(k1, k2) on one side and probes it with in_bloom_filter(hash(k1, k2)) on the other, drops all
-- matching rows when exactly one of the sides is vectorized.
set hive.mapred.mode=nonstrict;
set hive.explain.user=false;

create table partsupp_orc stored as orc as
select ps_partkey,
       ps_suppkey,
       ps_availqty,
       cast(ps_partkey % 100 - 50 as tinyint) as pk_tinyint,
       cast(ps_partkey - 100 as smallint)     as pk_smallint,
       cast(ps_suppkey - 5 as smallint)       as sk_smallint,
       cast(ps_availqty % 2 as boolean)       as avail_boolean,
       cast(ps_partkey as bigint)             as pk_bigint,
       cast(ps_suppkey as bigint)             as sk_bigint,
       cast(ps_partkey as string)             as pk_string
from partsupp;

-- Part 1: murmur_hash of INT-family column pairs must be equal in vectorized and row mode

explain vectorization detail
select sum(murmur_hash(ps_partkey, ps_suppkey)), sum(murmur_hash(pk_string, ps_suppkey)) from partsupp_orc;

-- int, int
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(ps_partkey, ps_suppkey)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(ps_partkey, ps_suppkey)) from partsupp_orc;

-- smallint, int
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(pk_smallint, ps_suppkey)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(pk_smallint, ps_suppkey)) from partsupp_orc;

-- int, smallint
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(ps_partkey, sk_smallint)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(ps_partkey, sk_smallint)) from partsupp_orc;

-- tinyint, smallint
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(pk_tinyint, sk_smallint)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(pk_tinyint, sk_smallint)) from partsupp_orc;

-- boolean, int
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(avail_boolean, ps_suppkey)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(avail_boolean, ps_suppkey)) from partsupp_orc;

-- int, boolean
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(ps_partkey, avail_boolean)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(ps_partkey, avail_boolean)) from partsupp_orc;

-- bigint, bigint
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(pk_bigint, sk_bigint)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(pk_bigint, sk_bigint)) from partsupp_orc;

-- bigint, smallint
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(pk_bigint, sk_smallint)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(pk_bigint, sk_smallint)) from partsupp_orc;

-- string, int
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(pk_string, ps_suppkey)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(pk_string, ps_suppkey)) from partsupp_orc;

-- string, smallint
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(pk_string, sk_smallint)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(pk_string, sk_smallint)) from partsupp_orc;

-- string, boolean
set hive.vectorized.execution.enabled=true;
select sum(murmur_hash(pk_string, avail_boolean)) from partsupp_orc;
set hive.vectorized.execution.enabled=false;
select sum(murmur_hash(pk_string, avail_boolean)) from partsupp_orc;

set hive.vectorized.execution.enabled=true;

-- Part 2: multi-column semijoin reducer where the probe side (ORC) is vectorized and the build
-- side (Parquet excluded from vectorization) is not
create table lineitem_orc stored as orc as
select l_orderkey, l_partkey, l_suppkey from lineitem;
create table partsupp_parquet stored as parquet as
select ps_partkey, ps_suppkey, ps_availqty from partsupp;
analyze table lineitem_orc compute statistics for columns;
analyze table partsupp_parquet compute statistics for columns;

set hive.vectorized.input.format.excludes=org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat;
-- Do not create semijoin reducers unless asked to by a hint
set hive.tez.bigtable.minsize.semijoin.reduction=100000000;
set hive.tez.dynamic.semijoin.reduction.multicolumn=true;

-- Without a semijoin reducer: 14 rows
set hive.tez.dynamic.semijoin.reduction=false;
select count(*)
from lineitem_orc li
         inner join partsupp_parquet ps on li.l_partkey = ps.ps_partkey and li.l_suppkey = ps.ps_suppkey
where ps.ps_availqty < 15;

-- With a multi-column semijoin reducer: still 14 rows
set hive.tez.dynamic.semijoin.reduction=true;

explain vectorization detail
select /*+ semi(ps, ps_partkey, li, 1000), semi(ps, ps_suppkey, li, 2000)*/ count(*)
from lineitem_orc li
         inner join partsupp_parquet ps on li.l_partkey = ps.ps_partkey and li.l_suppkey = ps.ps_suppkey
where ps.ps_availqty < 15;

select /*+ semi(ps, ps_partkey, li, 1000), semi(ps, ps_suppkey, li, 2000)*/ count(*)
from lineitem_orc li
         inner join partsupp_parquet ps on li.l_partkey = ps.ps_partkey and li.l_suppkey = ps.ps_suppkey
where ps.ps_availqty < 15;

-- Part 3: the same with three BIGINT keys
create table lineitem_orc_bigint stored as orc as
select l_orderkey,
       cast(l_partkey as bigint)                                  as l_partkey,
       cast(l_suppkey as bigint)                                  as l_suppkey,
       cast(l_partkey as bigint) * 10000 + cast(l_suppkey as bigint) as l_partsuppkey
from lineitem;
create table partsupp_parquet_bigint stored as parquet as
select cast(ps_partkey as bigint)                                    as ps_partkey,
       cast(ps_suppkey as bigint)                                    as ps_suppkey,
       cast(ps_partkey as bigint) * 10000 + cast(ps_suppkey as bigint) as ps_partsuppkey,
       ps_availqty
from partsupp;
analyze table lineitem_orc_bigint compute statistics for columns;
analyze table partsupp_parquet_bigint compute statistics for columns;

-- Without a semijoin reducer: 14 rows
set hive.tez.dynamic.semijoin.reduction=false;
select count(*)
from lineitem_orc_bigint li
         inner join partsupp_parquet_bigint ps on li.l_partkey = ps.ps_partkey and li.l_suppkey = ps.ps_suppkey
    and li.l_partsuppkey = ps.ps_partsuppkey
where ps.ps_availqty < 15;

-- With a multi-column semijoin reducer on all three keys: still 14 rows
set hive.tez.dynamic.semijoin.reduction=true;

-- The probe side filters on hash(hash(k1, k2), k3), i.e. the second hash hashes an INT (the result of the
-- first hash) and a BIGINT
explain vectorization expression
select /*+ semi(ps, ps_partkey, li, 1000), semi(ps, ps_suppkey, li, 1000), semi(ps, ps_partsuppkey, li, 1000)*/ count(*)
from lineitem_orc_bigint li
         inner join partsupp_parquet_bigint ps on li.l_partkey = ps.ps_partkey and li.l_suppkey = ps.ps_suppkey
    and li.l_partsuppkey = ps.ps_partsuppkey
where ps.ps_availqty < 15;

select /*+ semi(ps, ps_partkey, li, 1000), semi(ps, ps_suppkey, li, 1000), semi(ps, ps_partsuppkey, li, 1000)*/ count(*)
from lineitem_orc_bigint li
         inner join partsupp_parquet_bigint ps on li.l_partkey = ps.ps_partkey and li.l_suppkey = ps.ps_suppkey
    and li.l_partsuppkey = ps.ps_partsuppkey
where ps.ps_availqty < 15;
