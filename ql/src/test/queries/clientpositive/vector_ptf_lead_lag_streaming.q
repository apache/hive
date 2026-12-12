-- SORT_QUERY_RESULTS
set hive.explain.user=false;
-- Small reducer batches, so that values cross batch boundaries within a partition.
set hive.vectorized.testing.reducer.batch.size=2;
set hive.vectorized.ptf.max.memory.buffering.batch.count=25;

-- Vectorized lag (pure streaming) and lead (buffered), with constant and column default values.
-- Every query is run in row mode first, and the vectorized run must return the same rows.

DROP TABLE IF EXISTS vector_ptf_ll_small;

CREATE TABLE vector_ptf_ll_small(p string, idx int, pi int, i int, bi bigint, si smallint,
  ti tinyint, b boolean, d double, f float, dc decimal(10,2), dcl decimal(38,18), dt date,
  v int, vbi bigint) STORED AS ORC;

-- idx is unique. pi is the same for all rows of a p. v and vbi are used as default values.
INSERT INTO vector_ptf_ll_small VALUES
-- 'a': 9 rows, with NULLs in the first row, in the last row and in between
('a', 1, 100, NULL, NULL, 11, 1, true, 1.5, 0.5, 1.25, 1.000000000000000001, cast('2020-01-01' as date), 1, 100000000001),
('a', 2, 100, 20, 8589934592, NULL, 2, false, 2.5, 1.5, NULL, 2.000000000000000002, cast('2020-01-02' as date), 2, 100000000002),
('a', 3, 100, 30, 3, 33, NULL, NULL, NULL, 2.5, 3.75, NULL, NULL, 3, NULL),
('a', 4, 100, NULL, 4, 44, 4, true, 4.5, NULL, 4.5, 4.000000000000000004, cast('2020-01-04' as date), NULL, 100000000004),
('a', 5, 100, 50, -5, -55, -5, false, -5.5, -5.5, -5.25, -5.000000000000000005, cast('1999-12-31' as date), 5, 100000000005),
('a', 6, 100, 60, 6, 66, 6, true, 6.5, 6.5, 6.75, 6.5, cast('2020-01-06' as date), 6, 6),
('a', 7, 100, 70, NULL, 77, 7, NULL, 7.5, 7.5, NULL, 7.5, cast('2020-01-07' as date), 7, 7),
('a', 8, 100, 80, 8, NULL, 8, false, NULL, 8.5, 8.25, NULL, cast('2020-01-08' as date), 8, NULL),
('a', 9, 100, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 9, 9),
-- 'b': a single row
('b', 10, 200, 100, 100, 100, 10, true, 10.5, 10.5, 10.5, 10.5, cast('2020-02-10' as date), 110, 110),
-- 'c': exactly 3 rows, i is NULL in all of them
('c', 11, 300, NULL, 11, 11, 11, true, 11.5, 11.5, 11.11, 11.11, cast('2020-03-11' as date), 11, 11),
('c', 12, 300, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 12, 12),
('c', 13, 300, NULL, 13, 13, 13, false, 13.5, 13.5, 13.13, 13.13, cast('2020-03-13' as date), NULL, NULL),
-- NULL partition
(NULL, 14, NULL, 140, 140, 140, 14, true, 14.5, 14.5, 14.14, 14.14, cast('2020-04-14' as date), 14, 14),
(NULL, 15, NULL, NULL, 150, NULL, 15, NULL, 15.5, NULL, 15.15, NULL, cast('2020-04-15' as date), NULL, 15);


-- S1: lag only, so every evaluator streams (allEvaluatorsAreStreaming: true)
select "******** S1: all-streaming lag on int, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx, i, v,
lag(i) over w as lg1,
lag(i, 2) over w as lg2,
lag(i, 0) over w as lg0,
lag(i, 3, -1) over w as lg3d,
lag(i, 5, v) over w as lg5v,
lag(i, 20) over w as lg20,
lag(i, 1, null) over w as lg1n,
row_number() over w as rn,
rank() over w as rk,
first_value(i) over w as fv,
sum(i) over ws as rsum
from vector_ptf_ll_small
window w as (partition by p order by idx),
ws as (partition by p order by idx rows between unbounded preceding and current row);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization detail
select p, idx, i, v,
lag(i) over w as lg1,
lag(i, 2) over w as lg2,
lag(i, 0) over w as lg0,
lag(i, 3, -1) over w as lg3d,
lag(i, 5, v) over w as lg5v,
lag(i, 20) over w as lg20,
lag(i, 1, null) over w as lg1n,
row_number() over w as rn,
rank() over w as rk,
first_value(i) over w as fv,
sum(i) over ws as rsum
from vector_ptf_ll_small
window w as (partition by p order by idx),
ws as (partition by p order by idx rows between unbounded preceding and current row);

select "******** S1: all-streaming lag on int, VECTORIZED ********";
select p, idx, i, v,
lag(i) over w as lg1,
lag(i, 2) over w as lg2,
lag(i, 0) over w as lg0,
lag(i, 3, -1) over w as lg3d,
lag(i, 5, v) over w as lg5v,
lag(i, 20) over w as lg20,
lag(i, 1, null) over w as lg1n,
row_number() over w as rn,
rank() over w as rk,
first_value(i) over w as fv,
sum(i) over ws as rsum
from vector_ptf_ll_small
window w as (partition by p order by idx),
ws as (partition by p order by idx rows between unbounded preceding and current row);


-- S2: lead only, a buffered evaluator that writes its results when the batches are forwarded
select "******** S2: lead on int, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx, i, v,
lead(i) over w as ld1,
lead(i, 2) over w as ld2,
lead(i, 3, -1) over w as ld3d,
lead(i, 5, v) over w as ld5v,
lead(i, 20) over w as ld20,
lead(i, 1, null) over w as ld1n
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization detail
select p, idx, i, v,
lead(i) over w as ld1,
lead(i, 2) over w as ld2,
lead(i, 3, -1) over w as ld3d,
lead(i, 5, v) over w as ld5v,
lead(i, 20) over w as ld20,
lead(i, 1, null) over w as ld1n
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S2: lead on int, VECTORIZED ********";
select p, idx, i, v,
lead(i) over w as ld1,
lead(i, 2) over w as ld2,
lead(i, 3, -1) over w as ld3d,
lead(i, 5, v) over w as ld5v,
lead(i, 20) over w as ld20,
lead(i, 1, null) over w as ld1n
from vector_ptf_ll_small
window w as (partition by p order by idx);


-- S3: lag and lead mixed with non-streaming functions, so the partition is buffered and they are computed on replay
select "******** S3: lag and lead mixed with non-streaming functions, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx, i, d,
lag(i) over w as lg1,
lead(i, 2, v) over w as ld2v,
lead(dc, 1, dc) over w as ld_dc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as sp,
avg(d) over (partition by p order by idx rows between 2 preceding and unbounded following) as av,
cume_dist() over w as cd
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization detail
select p, idx, i, d,
lag(i) over w as lg1,
lead(i, 2, v) over w as ld2v,
lead(dc, 1, dc) over w as ld_dc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as sp,
avg(d) over (partition by p order by idx rows between 2 preceding and unbounded following) as av,
cume_dist() over w as cd
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S3: lag and lead mixed with non-streaming functions, VECTORIZED ********";
select p, idx, i, d,
lag(i) over w as lg1,
lead(i, 2, v) over w as ld2v,
lead(dc, 1, dc) over w as ld_dc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as sp,
avg(d) over (partition by p order by idx rows between 2 preceding and unbounded following) as av,
cume_dist() over w as cd
from vector_ptf_ll_small
window w as (partition by p order by idx);


-- S4: all the supported types, with constant defaults of another type that are converted to the type of the first argument
select "******** S4: types with converted constant defaults, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx,
lag(bi, 1, 7.9) over w as bi_lg,
lead(si, 1, '12') over w as si_ld,
lag(ti, 2, -1) over w as ti_lg,
lag(b) over w as b_lg,
lead(b, 1, true) over w as b_ld,
lag(d, 1, 1.5) over w as d_lg,
lead(d, 2, 2) over w as d_ld,
lag(f, 1, 0.25) over w as f_lg,
lag(dc, 1, 2.345) over w as dc_lg,
lead(dc, 1, 0) over w as dc_ld,
lead(dcl, 2, -1) over w as dcl_ld,
lag(dt, 1, date '2000-01-01') over w as dt_lg,
lead(dt) over w as dt_ld
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization detail
select p, idx,
lag(bi, 1, 7.9) over w as bi_lg,
lead(si, 1, '12') over w as si_ld,
lag(ti, 2, -1) over w as ti_lg,
lag(b) over w as b_lg,
lead(b, 1, true) over w as b_ld,
lag(d, 1, 1.5) over w as d_lg,
lead(d, 2, 2) over w as d_ld,
lag(f, 1, 0.25) over w as f_lg,
lag(dc, 1, 2.345) over w as dc_lg,
lead(dc, 1, 0) over w as dc_ld,
lead(dcl, 2, -1) over w as dcl_ld,
lag(dt, 1, date '2000-01-01') over w as dt_lg,
lead(dt) over w as dt_ld
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S4: types with converted constant defaults, VECTORIZED ********";
select p, idx,
lag(bi, 1, 7.9) over w as bi_lg,
lead(si, 1, '12') over w as si_ld,
lag(ti, 2, -1) over w as ti_lg,
lag(b) over w as b_lg,
lead(b, 1, true) over w as b_ld,
lag(d, 1, 1.5) over w as d_lg,
lead(d, 2, 2) over w as d_ld,
lag(f, 1, 0.25) over w as f_lg,
lag(dc, 1, 2.345) over w as dc_lg,
lead(dc, 1, 0) over w as dc_ld,
lead(dcl, 2, -1) over w as dcl_ld,
lag(dt, 1, date '2000-01-01') over w as dt_lg,
lead(dt) over w as dt_ld
from vector_ptf_ll_small
window w as (partition by p order by idx);


-- S5: column and expression defaults of the same type as the first argument (dc is read as DECIMAL_64)
select "******** S5: same-type column and expression defaults, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx,
lag(dc, 1, dc) over w as dc_lg,
lead(d, 2, d) over w as d_ld,
lag(bi, 3, vbi) over w as bi_lg,
lead(i, 1, v) over w as i_ld,
lead(dc, 2, dc) over w as dc_ld,
lead(i, 1, i + 1) over w as i_ld_expr,
lag(d, 2, d * 2) over w as d_lg_expr
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
select "******** S5: same-type column and expression defaults, VECTORIZED ********";
select p, idx,
lag(dc, 1, dc) over w as dc_lg,
lead(d, 2, d) over w as d_ld,
lag(bi, 3, vbi) over w as bi_lg,
lead(i, 1, v) over w as i_ld,
lead(dc, 2, dc) over w as dc_ld,
lead(i, 1, i + 1) over w as i_ld_expr,
lag(d, 2, d * 2) over w as d_lg_expr
from vector_ptf_ll_small
window w as (partition by p order by idx);


-- S6: expression arguments, and lag and lead inside expressions
select "******** S6: expressions, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx, i, d, dc,
lag(i + 1) over w as lg_i1,
lead(d * 2, 1, 0) over w as ld_d2,
i - lag(i) over w as i_diff,
coalesce(lead(dc) over w, 0) as ld_dc0
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
select "******** S6: expressions, VECTORIZED ********";
select p, idx, i, d, dc,
lag(i + 1) over w as lg_i1,
lead(d * 2, 1, 0) over w as ld_d2,
i - lag(i) over w as i_diff,
coalesce(lead(dc) over w, 0) as ld_dc0
from vector_ptf_ll_small
window w as (partition by p order by idx);


-- S7: partition-only column (pi) as the argument or the default, which is not buffered with the batches
select "******** S7: partition-only column, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx, pi, i,
lag(pi) over w as lg_pi,
lag(i, 2, pi) over w as lg_i2pi,
lead(i, 1, pi) over w as ld_i1pi
from vector_ptf_ll_small
window w as (partition by pi order by idx);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization detail
select p, idx, pi, i,
lag(pi) over w as lg_pi,
lag(i, 2, pi) over w as lg_i2pi,
lead(i, 1, pi) over w as ld_i1pi
from vector_ptf_ll_small
window w as (partition by pi order by idx);

select "******** S7: partition-only column, VECTORIZED ********";
select p, idx, pi, i,
lag(pi) over w as lg_pi,
lag(i, 2, pi) over w as lg_i2pi,
lead(i, 1, pi) over w as ld_i1pi
from vector_ptf_ll_small
window w as (partition by pi order by idx);


-- S8: no PARTITION BY, a single partition over the whole table
select "******** S8: no PARTITION BY, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select idx, i,
lag(i) over w as lg1,
lag(i, 4, 0) over w as lg4d,
lead(i, 2) over w as ld2
from vector_ptf_ll_small
window w as (order by idx);

set hive.vectorized.execution.ptf.enabled=true;
select "******** S8: no PARTITION BY, VECTORIZED ********";
select idx, i,
lag(i) over w as lg1,
lag(i, 4, 0) over w as lg4d,
lead(i, 2) over w as ld2
from vector_ptf_ll_small
window w as (order by idx);


-- S9: descending order, and NULLS FIRST and NULLS LAST on a non-unique key
select "******** S9: ordering variants, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx, i, d,
lag(i) over (partition by p order by idx desc) as lg_desc,
lead(i, 1, -1) over (partition by p order by idx desc) as ld_desc,
lag(d) over (partition by p order by i nulls first, idx) as lgd_nf,
lead(d) over (partition by p order by i desc nulls last, idx) as ldd_nl
from vector_ptf_ll_small;

set hive.vectorized.execution.ptf.enabled=true;
select "******** S9: ordering variants, VECTORIZED ********";
select p, idx, i, d,
lag(i) over (partition by p order by idx desc) as lg_desc,
lead(i, 1, -1) over (partition by p order by idx desc) as ld_desc,
lag(d) over (partition by p order by i nulls first, idx) as lgd_nf,
lead(d) over (partition by p order by i desc nulls last, idx) as ldd_nl
from vector_ptf_ll_small;


-- S10: PARTITION BY only (arbitrary row order), so check aggregates over pi, which is constant per partition
select "******** S10a: lag with PARTITION BY only, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select pi, count(*) as cnt, count(lg) as c1, sum(lg) as s1, count(lg2) as c2, sum(lg2) as s2
from (select pi, lag(pi) over (partition by pi) lg, lag(pi, 2, -1) over (partition by pi) lg2
from vector_ptf_ll_small) t group by pi;

set hive.vectorized.execution.ptf.enabled=true;
select "******** S10a: lag with PARTITION BY only, VECTORIZED ********";
select pi, count(*) as cnt, count(lg) as c1, sum(lg) as s1, count(lg2) as c2, sum(lg2) as s2
from (select pi, lag(pi) over (partition by pi) lg, lag(pi, 2, -1) over (partition by pi) lg2
from vector_ptf_ll_small) t group by pi;

select "******** S10b: lead with PARTITION BY only, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select pi, count(*) as cnt, count(ld) as c1, sum(ld) as s1, count(ld2) as c2, sum(ld2) as s2
from (select pi, lead(pi) over (partition by pi) ld, lead(pi, 2, -1) over (partition by pi) ld2
from vector_ptf_ll_small) t group by pi;

set hive.vectorized.execution.ptf.enabled=true;
select "******** S10b: lead with PARTITION BY only, VECTORIZED ********";
select pi, count(*) as cnt, count(ld) as c1, sum(ld) as s1, count(ld2) as c2, sum(ld2) as s2
from (select pi, lead(pi) over (partition by pi) ld, lead(pi, 2, -1) over (partition by pi) ld2
from vector_ptf_ll_small) t group by pi;


-- S11: S1, S2 and S3 vectorized again with other reducer batch sizes, and with the default one (-1)
set hive.vectorized.execution.ptf.enabled=true;

set hive.vectorized.testing.reducer.batch.size=1;

select "******** S11: batch size 1, S1 ********";
select p, idx, i, v,
lag(i) over w as lg1,
lag(i, 2) over w as lg2,
lag(i, 0) over w as lg0,
lag(i, 3, -1) over w as lg3d,
lag(i, 5, v) over w as lg5v,
lag(i, 20) over w as lg20,
lag(i, 1, null) over w as lg1n,
row_number() over w as rn,
rank() over w as rk,
first_value(i) over w as fv,
sum(i) over ws as rsum
from vector_ptf_ll_small
window w as (partition by p order by idx),
ws as (partition by p order by idx rows between unbounded preceding and current row);

select "******** S11: batch size 1, S2 ********";
select p, idx, i, v,
lead(i) over w as ld1,
lead(i, 2) over w as ld2,
lead(i, 3, -1) over w as ld3d,
lead(i, 5, v) over w as ld5v,
lead(i, 20) over w as ld20,
lead(i, 1, null) over w as ld1n
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S11: batch size 1, S3 ********";
select p, idx, i, d,
lag(i) over w as lg1,
lead(i, 2, v) over w as ld2v,
lead(dc, 1, dc) over w as ld_dc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as sp,
avg(d) over (partition by p order by idx rows between 2 preceding and unbounded following) as av,
cume_dist() over w as cd
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.testing.reducer.batch.size=3;

select "******** S11: batch size 3, S1 ********";
select p, idx, i, v,
lag(i) over w as lg1,
lag(i, 2) over w as lg2,
lag(i, 0) over w as lg0,
lag(i, 3, -1) over w as lg3d,
lag(i, 5, v) over w as lg5v,
lag(i, 20) over w as lg20,
lag(i, 1, null) over w as lg1n,
row_number() over w as rn,
rank() over w as rk,
first_value(i) over w as fv,
sum(i) over ws as rsum
from vector_ptf_ll_small
window w as (partition by p order by idx),
ws as (partition by p order by idx rows between unbounded preceding and current row);

select "******** S11: batch size 3, S2 ********";
select p, idx, i, v,
lead(i) over w as ld1,
lead(i, 2) over w as ld2,
lead(i, 3, -1) over w as ld3d,
lead(i, 5, v) over w as ld5v,
lead(i, 20) over w as ld20,
lead(i, 1, null) over w as ld1n
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S11: batch size 3, S3 ********";
select p, idx, i, d,
lag(i) over w as lg1,
lead(i, 2, v) over w as ld2v,
lead(dc, 1, dc) over w as ld_dc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as sp,
avg(d) over (partition by p order by idx rows between 2 preceding and unbounded following) as av,
cume_dist() over w as cd
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.testing.reducer.batch.size=-1;

select "******** S11: default batch size, S1 ********";
select p, idx, i, v,
lag(i) over w as lg1,
lag(i, 2) over w as lg2,
lag(i, 0) over w as lg0,
lag(i, 3, -1) over w as lg3d,
lag(i, 5, v) over w as lg5v,
lag(i, 20) over w as lg20,
lag(i, 1, null) over w as lg1n,
row_number() over w as rn,
rank() over w as rk,
first_value(i) over w as fv,
sum(i) over ws as rsum
from vector_ptf_ll_small
window w as (partition by p order by idx),
ws as (partition by p order by idx rows between unbounded preceding and current row);

select "******** S11: default batch size, S2 ********";
select p, idx, i, v,
lead(i) over w as ld1,
lead(i, 2) over w as ld2,
lead(i, 3, -1) over w as ld3d,
lead(i, 5, v) over w as ld5v,
lead(i, 20) over w as ld20,
lead(i, 1, null) over w as ld1n
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S11: default batch size, S3 ********";
select p, idx, i, d,
lag(i) over w as lg1,
lead(i, 2, v) over w as ld2v,
lead(dc, 1, dc) over w as ld_dc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as sp,
avg(d) over (partition by p order by idx rows between 2 preceding and unbounded following) as av,
cume_dist() over w as cd
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.testing.reducer.batch.size=2;


-- S12: S2 and S3 vectorized with a single batch kept in memory, so the partitions are spilled
set hive.vectorized.ptf.max.memory.buffering.batch.count=1;

select "******** S12: spill, S2 ********";
select p, idx, i, v,
lead(i) over w as ld1,
lead(i, 2) over w as ld2,
lead(i, 3, -1) over w as ld3d,
lead(i, 5, v) over w as ld5v,
lead(i, 20) over w as ld20,
lead(i, 1, null) over w as ld1n
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S12: spill, S3 ********";
select p, idx, i, d,
lag(i) over w as lg1,
lead(i, 2, v) over w as ld2v,
lead(dc, 1, dc) over w as ld_dc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as sp,
avg(d) over (partition by p order by idx rows between 2 preceding and unbounded following) as av,
cume_dist() over w as cd
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.ptf.max.memory.buffering.batch.count=25;


-- S13: defaults of another type, converted to the type of the first argument like in row mode
select "******** S13: defaults of another type, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx, i, bi, d, dc,
lag(i, 1, bi) over w as i_lg_bi,
lag(i, 2, bi) over w as i_lg2_bi,
lead(i, 1, d * 2) over w as i_ld_d2,
lead(i, 1, concat(idx, '')) over w as i_ld_str,
lag(d, 1, i) over w as d_lg_i,
lag(bi, 1, dc) over w as bi_lg_dc,
lag(dc, 1, dcl) over w as dc_lg_dcl,
lag(dc, 2, dcl * 100000000) over w as dc_lg2_big,
lead(dc, 1, d) over w as dc_ld_d,
lead(dc, 2, d * 1000000000) over w as dc_ld2_big
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization detail
select p, idx, i, bi, d, dc,
lag(i, 1, bi) over w as i_lg_bi,
lag(i, 2, bi) over w as i_lg2_bi,
lead(i, 1, d * 2) over w as i_ld_d2,
lead(i, 1, concat(idx, '')) over w as i_ld_str,
lag(d, 1, i) over w as d_lg_i,
lag(bi, 1, dc) over w as bi_lg_dc,
lag(dc, 1, dcl) over w as dc_lg_dcl,
lag(dc, 2, dcl * 100000000) over w as dc_lg2_big,
lead(dc, 1, d) over w as dc_ld_d,
lead(dc, 2, d * 1000000000) over w as dc_ld2_big
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S13: defaults of another type, VECTORIZED ********";
select p, idx, i, bi, d, dc,
lag(i, 1, bi) over w as i_lg_bi,
lag(i, 2, bi) over w as i_lg2_bi,
lead(i, 1, d * 2) over w as i_ld_d2,
lead(i, 1, concat(idx, '')) over w as i_ld_str,
lag(d, 1, i) over w as d_lg_i,
lag(bi, 1, dc) over w as bi_lg_dc,
lag(dc, 1, dcl) over w as dc_lg_dcl,
lag(dc, 2, dcl * 100000000) over w as dc_lg2_big,
lead(dc, 1, d) over w as dc_ld_d,
lead(dc, 2, d * 1000000000) over w as dc_ld2_big
from vector_ptf_ll_small
window w as (partition by p order by idx);


-- S14: decimal constant defaults that do not fit the precision, the scale or both of the first
-- argument
select "******** S14: decimal constant defaults, ROW MODE ********";
set hive.vectorized.execution.ptf.enabled=false;
select p, idx, dc, dcl,
lag(dc, 1, 123456789.5) over w as dc_lg_prec,
lag(dc, 1, 1.005) over w as dc_lg_scale,
lag(dc, 1, 99999999.999) over w as dc_lg_both,
lead(dc, 1, -0.004) over w as dc_ld_round0,
lead(dcl, 1, 123456789012345678901.5) over w as dcl_ld_prec,
lead(dcl, 1, 1.0000000000000000005) over w as dcl_ld_scale
from vector_ptf_ll_small
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization detail
select p, idx, dc, dcl,
lag(dc, 1, 123456789.5) over w as dc_lg_prec,
lag(dc, 1, 1.005) over w as dc_lg_scale,
lag(dc, 1, 99999999.999) over w as dc_lg_both,
lead(dc, 1, -0.004) over w as dc_ld_round0,
lead(dcl, 1, 123456789012345678901.5) over w as dcl_ld_prec,
lead(dcl, 1, 1.0000000000000000005) over w as dcl_ld_scale
from vector_ptf_ll_small
window w as (partition by p order by idx);

select "******** S14: decimal constant defaults, VECTORIZED ********";
select p, idx, dc, dcl,
lag(dc, 1, 123456789.5) over w as dc_lg_prec,
lag(dc, 1, 1.005) over w as dc_lg_scale,
lag(dc, 1, 99999999.999) over w as dc_lg_both,
lead(dc, 1, -0.004) over w as dc_ld_round0,
lead(dcl, 1, 123456789012345678901.5) over w as dcl_ld_prec,
lead(dcl, 1, 1.0000000000000000005) over w as dcl_ld_scale
from vector_ptf_ll_small
window w as (partition by p order by idx);


-- A bigger table: 3 partitions of ~1667 rows, with NULLs in i, d and dc
DROP TABLE IF EXISTS vector_ptf_ll_big;

CREATE TABLE vector_ptf_ll_big(idx int, p int, i int, d double, dc decimal(12,3)) STORED AS ORC;

INSERT INTO vector_ptf_ll_big
select pos, pos % 3,
case when pos % 11 = 0 then null else pos % 97 end,
cast(case when pos % 13 = 0 then null else pos % 89 end as double),
cast(case when pos % 17 = 0 then null else pos / 7 end as decimal(12,3))
from (select posexplode(split(space(4999), ' ')) as (pos, val)) t;

select count(*), count(i), count(d), count(dc), min(idx), max(idx) from vector_ptf_ll_big;


-- B1: lag and lead with large amounts and heavy spilling, the vectorized result must equal the row mode result
select "******** B1: mixed lag and lead, small batches, spilling ********";
set hive.vectorized.testing.reducer.batch.size=7;
set hive.vectorized.ptf.max.memory.buffering.batch.count=1;

DROP TABLE IF EXISTS vector_ptf_ll_big_rowmode;
DROP TABLE IF EXISTS vector_ptf_ll_big_vec;

set hive.vectorized.execution.ptf.enabled=false;
create table vector_ptf_ll_big_rowmode stored as orc as
select idx, p, i, d, dc,
lag(i) over w as lg1,
lag(i, 1500) over w as lg1500,
lag(i, 3, 0) over w as lg3,
lead(i) over w as ld1,
lead(i, 1500, -1) over w as ld1500,
lead(d, 7, d) over w as ldd,
lag(dc, 2, dc) over w as lgdc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as s
from vector_ptf_ll_big
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization
select idx, p, i, d, dc,
lag(i) over w as lg1,
lag(i, 1500) over w as lg1500,
lag(i, 3, 0) over w as lg3,
lead(i) over w as ld1,
lead(i, 1500, -1) over w as ld1500,
lead(d, 7, d) over w as ldd,
lag(dc, 2, dc) over w as lgdc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as s
from vector_ptf_ll_big
window w as (partition by p order by idx);

create table vector_ptf_ll_big_vec stored as orc as
select idx, p, i, d, dc,
lag(i) over w as lg1,
lag(i, 1500) over w as lg1500,
lag(i, 3, 0) over w as lg3,
lead(i) over w as ld1,
lead(i, 1500, -1) over w as ld1500,
lead(d, 7, d) over w as ldd,
lag(dc, 2, dc) over w as lgdc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as s
from vector_ptf_ll_big
window w as (partition by p order by idx);

-- Expected: 0
select count(*) as mismatches
from vector_ptf_ll_big_rowmode r full outer join vector_ptf_ll_big_vec v on r.idx = v.idx
where r.idx is null or v.idx is null
or not (r.p <=> v.p and r.i <=> v.i and r.d <=> v.d and r.dc <=> v.dc
and r.lg1 <=> v.lg1 and r.lg1500 <=> v.lg1500 and r.lg3 <=> v.lg3
and r.ld1 <=> v.ld1 and r.ld1500 <=> v.ld1500 and r.ldd <=> v.ldd
and r.lgdc <=> v.lgdc and r.s <=> v.s);

select p, count(*) as cnt, count(lg1) as c_lg1, sum(lg1) as s_lg1, sum(lg1500) as s_lg1500, sum(lg3) as s_lg3,
sum(ld1) as s_ld1, sum(ld1500) as s_ld1500, sum(ldd) as s_ldd, sum(lgdc) as s_lgdc, sum(s) as s_s
from vector_ptf_ll_big_rowmode group by p;

select p, count(*) as cnt, count(lg1) as c_lg1, sum(lg1) as s_lg1, sum(lg1500) as s_lg1500, sum(lg3) as s_lg3,
sum(ld1) as s_ld1, sum(ld1500) as s_ld1500, sum(ldd) as s_ldd, sum(lgdc) as s_lgdc, sum(s) as s_s
from vector_ptf_ll_big_vec group by p;


-- B2: lag only on the big table, so every evaluator streams (the ring of 2000 values is longer than a partition)
select "******** B2: all-streaming lag, small batches ********";
DROP TABLE IF EXISTS vector_ptf_ll_big_lag_rowmode;
DROP TABLE IF EXISTS vector_ptf_ll_big_lag_vec;

set hive.vectorized.execution.ptf.enabled=false;
create table vector_ptf_ll_big_lag_rowmode stored as orc as
select idx, p,
lag(i) over w as lg1,
lag(i, 1500) over w as lg1500,
lag(d, 2000, -1) over w as lgd,
lag(dc, 3, dc) over w as lgdc,
row_number() over w as rn
from vector_ptf_ll_big
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
explain vectorization detail
select idx, p,
lag(i) over w as lg1,
lag(i, 1500) over w as lg1500,
lag(d, 2000, -1) over w as lgd,
lag(dc, 3, dc) over w as lgdc,
row_number() over w as rn
from vector_ptf_ll_big
window w as (partition by p order by idx);

create table vector_ptf_ll_big_lag_vec stored as orc as
select idx, p,
lag(i) over w as lg1,
lag(i, 1500) over w as lg1500,
lag(d, 2000, -1) over w as lgd,
lag(dc, 3, dc) over w as lgdc,
row_number() over w as rn
from vector_ptf_ll_big
window w as (partition by p order by idx);

-- Expected: 0
select count(*) as mismatches
from vector_ptf_ll_big_lag_rowmode r full outer join vector_ptf_ll_big_lag_vec v on r.idx = v.idx
where r.idx is null or v.idx is null
or not (r.p <=> v.p and r.lg1 <=> v.lg1 and r.lg1500 <=> v.lg1500 and r.lgd <=> v.lgd
and r.lgdc <=> v.lgdc and r.rn <=> v.rn);

select p, count(*) as cnt, count(lg1) as c_lg1, sum(lg1) as s_lg1, count(lg1500) as c_lg1500, sum(lg1500) as s_lg1500,
sum(lgd) as s_lgd, sum(lgdc) as s_lgdc, sum(rn) as s_rn
from vector_ptf_ll_big_lag_rowmode group by p;

select p, count(*) as cnt, count(lg1) as c_lg1, sum(lg1) as s_lg1, count(lg1500) as c_lg1500, sum(lg1500) as s_lg1500,
sum(lgd) as s_lgd, sum(lgdc) as s_lgdc, sum(rn) as s_rn
from vector_ptf_ll_big_lag_vec group by p;


-- B3: the query of B1 again with the default reducer batch size and the default number of buffered batches
select "******** B3: mixed lag and lead, default batches ********";
set hive.vectorized.testing.reducer.batch.size=-1;
set hive.vectorized.ptf.max.memory.buffering.batch.count=25;

DROP TABLE IF EXISTS vector_ptf_ll_big_rowmode2;
DROP TABLE IF EXISTS vector_ptf_ll_big_vec2;

set hive.vectorized.execution.ptf.enabled=false;
create table vector_ptf_ll_big_rowmode2 stored as orc as
select idx, p, i, d, dc,
lag(i) over w as lg1,
lag(i, 1500) over w as lg1500,
lag(i, 3, 0) over w as lg3,
lead(i) over w as ld1,
lead(i, 1500, -1) over w as ld1500,
lead(d, 7, d) over w as ldd,
lag(dc, 2, dc) over w as lgdc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as s
from vector_ptf_ll_big
window w as (partition by p order by idx);

set hive.vectorized.execution.ptf.enabled=true;
create table vector_ptf_ll_big_vec2 stored as orc as
select idx, p, i, d, dc,
lag(i) over w as lg1,
lag(i, 1500) over w as lg1500,
lag(i, 3, 0) over w as lg3,
lead(i) over w as ld1,
lead(i, 1500, -1) over w as ld1500,
lead(d, 7, d) over w as ldd,
lag(dc, 2, dc) over w as lgdc,
sum(i) over (partition by p order by idx rows between unbounded preceding and unbounded following) as s
from vector_ptf_ll_big
window w as (partition by p order by idx);

-- Expected: 0
select count(*) as mismatches
from vector_ptf_ll_big_rowmode2 r full outer join vector_ptf_ll_big_vec2 v on r.idx = v.idx
where r.idx is null or v.idx is null
or not (r.p <=> v.p and r.i <=> v.i and r.d <=> v.d and r.dc <=> v.dc
and r.lg1 <=> v.lg1 and r.lg1500 <=> v.lg1500 and r.lg3 <=> v.lg3
and r.ld1 <=> v.ld1 and r.ld1500 <=> v.ld1500 and r.ldd <=> v.ldd
and r.lgdc <=> v.lgdc and r.s <=> v.s);
