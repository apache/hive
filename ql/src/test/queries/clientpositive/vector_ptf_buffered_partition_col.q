--! qt:dataset:cbo_t1

-- Case 1: PARTITION BY and ORDER BY are identical (vectorized).
explain vectorization detail
select key, sum(c_float) over(partition by c_float order by c_float) as s
from cbo_t1 order by key, s;

select key, sum(c_float) over(partition by c_float order by c_float) as s
from cbo_t1 order by key, s;

-- Case 2: multiple partition columns with partial ORDER BY overlap; arg avoids partition-only cols (vectorized).
explain vectorization detail
select key, sum(c_float) over(partition by c_float, key order by c_float, value) as s
from cbo_t1 order by key, s;

select key, sum(c_float) over(partition by c_float, key order by c_float, value) as s
from cbo_t1 order by key, s;

-- Case 3: partition-only column referenced directly as a column argument (vectorized).
explain vectorization detail
select key, sum(c_float) over(partition by c_float order by key) as s
from cbo_t1 order by key, s;

select key, sum(c_float) over(partition by c_float order by key) as s
from cbo_t1 order by key, s;

-- Case 4: partition-only column inside an expression argument (vectorized).
explain vectorization detail
select key, sum(c_float + 1) over(partition by c_float order by key) as s
from cbo_t1 order by key, s;

select key, sum(c_float + 1) over(partition by c_float order by key) as s
from cbo_t1 order by key, s;

-- Case 5: PARTITION BY expression; direct column arg is a leaf of that expr, not the partition expr (vectorized).
explain vectorization detail
select key, sum(c_float) over(partition by c_float + 1 order by key) as s
from cbo_t1 order by key, s;

select key, sum(c_float) over(partition by c_float + 1 order by key) as s
from cbo_t1 order by key, s;

-- Case 6: long partition-only column (vectorized).
explain vectorization detail
select key, sum(c_int) over(partition by c_int order by key) as s
from cbo_t1 order by key, s;

select key, sum(c_int) over(partition by c_int order by key) as s
from cbo_t1 order by key, s;

-- p_* is PARTITION BY only, o is ORDER BY, and a is a different value column.
create table vector_ptf_part_only_col (
  p_long bigint,
  p_dec decimal(12,2),
  p_str string,
  o int,
  a int
) stored as orc;

insert into vector_ptf_part_only_col values
  (10, 1.50, 'aa', 1, 100),
  (10, 1.50, 'aa', 2, 200),
  (10, 1.50, 'aa', 3, 300),
  (20, 2.25, 'bb', 4, 400),
  (20, 2.25, 'bb', 5, 500),
  (20, 2.25, 'bb', 1, 600);

-- Case 7: decimal partition-only column (vectorized).
explain vectorization detail
select p_dec, o, sum(p_dec) over(partition by p_dec order by o) as s
from vector_ptf_part_only_col order by p_dec, o;

select p_dec, o, sum(p_dec) over(partition by p_dec order by o) as s
from vector_ptf_part_only_col order by p_dec, o;

-- Case 8: string partition-only column. Only count and count(distinct) vectorize strings.
explain vectorization detail
select p_str, o,
  count(p_str) over(partition by p_str order by o) as c,
  count(distinct p_str) over(partition by p_str order by o) as cd
from vector_ptf_part_only_col order by p_str, o;

select p_str, o,
  count(p_str) over(partition by p_str order by o) as c,
  count(distinct p_str) over(partition by p_str order by o) as cd
from vector_ptf_part_only_col order by p_str, o;

-- Case 9: other evaluators over a partition-only column (vectorized).
explain vectorization detail
select p_long, o,
  avg(p_long) over(partition by p_long order by o) as a,
  count(p_long) over(partition by p_long order by o) as c,
  min(p_long) over(partition by p_long order by o) as mn,
  max(p_long) over(partition by p_long order by o) as mx,
  first_value(p_long) over(partition by p_long order by o) as fv,
  last_value(p_long) over(partition by p_long order by o) as lv
from vector_ptf_part_only_col order by p_long, o;

select p_long, o,
  avg(p_long) over(partition by p_long order by o) as a,
  count(p_long) over(partition by p_long order by o) as c,
  min(p_long) over(partition by p_long order by o) as mn,
  max(p_long) over(partition by p_long order by o) as mx,
  first_value(p_long) over(partition by p_long order by o) as fv,
  last_value(p_long) over(partition by p_long order by o) as lv
from vector_ptf_part_only_col order by p_long, o;

-- Case 10: lead/lag default is the partition-only column, which differs from the order column.
-- The first lag and the last lead of each partition must be p_long, not o.
explain vectorization detail
select p_long, o, a,
  lag(a, 1, p_long) over(partition by p_long order by o) as lag_p,
  lead(a, 1, p_long) over(partition by p_long order by o) as lead_p
from vector_ptf_part_only_col order by p_long, o;

select p_long, o, a,
  lag(a, 1, p_long) over(partition by p_long order by o) as lag_p,
  lead(a, 1, p_long) over(partition by p_long order by o) as lead_p
from vector_ptf_part_only_col order by p_long, o;

-- p1 and p2 are PARTITION BY only, o is ORDER BY, and a is neither.
create table vector_ptf_part_only_lead_lag(p1 bigint, p2 bigint, o int, a bigint) stored as orc;

insert into vector_ptf_part_only_lead_lag values
  (10, 100, 1, 1000),
  (10, 100, 2, 2000),
  (10, 100, 3, 3000),
  (20, 200, 1, 4000),
  (20, 200, 4, 5000),
  (20, 200, 5, 6000);

-- Case 11: lead/lag argument is the partition-only column; default is a different column.
explain vectorization detail
select p1, p2, o, a,
  lag(p1, 1, a) over(partition by p1, p2 order by o) as lag_p,
  lead(p1, 1, a) over(partition by p1, p2 order by o) as lead_p
from vector_ptf_part_only_lead_lag order by p1, o;

select p1, p2, o, a,
  lag(p1, 1, a) over(partition by p1, p2 order by o) as lag_p,
  lead(p1, 1, a) over(partition by p1, p2 order by o) as lead_p
from vector_ptf_part_only_lead_lag order by p1, o;

-- Case 12: both the lead/lag argument and the default are partition-only columns.
explain vectorization detail
select p1, p2, o,
  lag(p1, 1, p2) over(partition by p1, p2 order by o) as lag_p,
  lead(p1, 1, p2) over(partition by p1, p2 order by o) as lead_p
from vector_ptf_part_only_lead_lag order by p1, o;

select p1, p2, o,
  lag(p1, 1, p2) over(partition by p1, p2 order by o) as lag_p,
  lead(p1, 1, p2) over(partition by p1, p2 order by o) as lead_p
from vector_ptf_part_only_lead_lag order by p1, o;

-- Case 13: streaming sum reads the partition-only column from the forwarded batch, next to a
-- non-streaming lag whose default is a constant, so the partition column is not buffered for it.
explain vectorization detail
select p_long, o, a,
  sum(p_long) over(partition by p_long order by o rows between unbounded preceding and current row) as s,
  lag(a, 1, 0) over(partition by p_long order by o) as lag_a
from vector_ptf_part_only_col order by p_long, o;

select p_long, o, a,
  sum(p_long) over(partition by p_long order by o rows between unbounded preceding and current row) as s,
  lag(a, 1, 0) over(partition by p_long order by o) as lag_a
from vector_ptf_part_only_col order by p_long, o;

-- Case 14: spill while reading a partition-only column from the packed buffer.
set hive.vectorized.ptf.max.memory.buffering.batch.count=1;
set hive.vectorized.testing.reducer.batch.size=2;

explain vectorization detail
select p_long, o, a,
  sum(p_long) over(partition by p_long order by o) as s,
  lag(a, 1, p_long) over(partition by p_long order by o) as lag_p
from vector_ptf_part_only_col order by p_long, o;

select p_long, o, a,
  sum(p_long) over(partition by p_long order by o) as s,
  lag(a, 1, p_long) over(partition by p_long order by o) as lag_p
from vector_ptf_part_only_col order by p_long, o;

-- Case 15: one query, three windows. Each PARTITION BY column is disjoint from its ORDER BY
-- column, and the three windows share no columns, so each is its own operator.
-- first_value is pure streaming and reads only p_pure from the batch it is given.
-- ntile is group-aggregated streaming and reads only p_grp from the forwarded batch.
-- sum is not streaming and reads only p_buf from the packed buffer.
set hive.vectorized.ptf.max.memory.buffering.batch.count=25;
set hive.vectorized.testing.reducer.batch.size=-1;

create table vector_ptf_evaluator_kinds (
  p_pure bigint,
  o_pure int,
  p_grp int,
  o_grp int,
  p_buf bigint,
  o_buf int
) stored as orc;

insert into vector_ptf_evaluator_kinds values
  (10, 1, 2, 1, 100, 1),
  (10, 2, 2, 2, 100, 2),
  (10, 3, 2, 3, 100, 3),
  (20, 1, 3, 1, 200, 1),
  (20, 2, 3, 2, 200, 2),
  (20, 3, 3, 3, 200, 3);

explain vectorization detail
select p_pure, o_pure, p_grp, o_grp, p_buf, o_buf,
  first_value(p_pure) over(partition by p_pure order by o_pure) as pure_s,
  ntile(p_grp) over(partition by p_grp order by o_grp) as grp_s,
  sum(p_buf) over(partition by p_buf order by o_buf) as buf_s
from vector_ptf_evaluator_kinds
order by p_pure, o_pure, p_grp, o_grp, p_buf, o_buf;

select p_pure, o_pure, p_grp, o_grp, p_buf, o_buf,
  first_value(p_pure) over(partition by p_pure order by o_pure) as pure_s,
  ntile(p_grp) over(partition by p_grp order by o_grp) as grp_s,
  sum(p_buf) over(partition by p_buf order by o_buf) as buf_s
from vector_ptf_evaluator_kinds
order by p_pure, o_pure, p_grp, o_grp, p_buf, o_buf;

-- Same SELECT results with vectorized execution disabled. Explains are omitted.
set hive.vectorized.execution.enabled=false;

select key, sum(c_float) over(partition by c_float order by c_float) as s
from cbo_t1 order by key, s;

select key, sum(c_float) over(partition by c_float, key order by c_float, value) as s
from cbo_t1 order by key, s;

select key, sum(c_float) over(partition by c_float order by key) as s
from cbo_t1 order by key, s;

select key, sum(c_float + 1) over(partition by c_float order by key) as s
from cbo_t1 order by key, s;

select key, sum(c_float) over(partition by c_float + 1 order by key) as s
from cbo_t1 order by key, s;

select key, sum(c_int) over(partition by c_int order by key) as s
from cbo_t1 order by key, s;

select p_dec, o, sum(p_dec) over(partition by p_dec order by o) as s
from vector_ptf_part_only_col order by p_dec, o;

select p_str, o,
  count(p_str) over(partition by p_str order by o) as c,
  count(distinct p_str) over(partition by p_str order by o) as cd
from vector_ptf_part_only_col order by p_str, o;

select p_long, o,
  avg(p_long) over(partition by p_long order by o) as a,
  count(p_long) over(partition by p_long order by o) as c,
  min(p_long) over(partition by p_long order by o) as mn,
  max(p_long) over(partition by p_long order by o) as mx,
  first_value(p_long) over(partition by p_long order by o) as fv,
  last_value(p_long) over(partition by p_long order by o) as lv
from vector_ptf_part_only_col order by p_long, o;

select p_long, o, a,
  lag(a, 1, p_long) over(partition by p_long order by o) as lag_p,
  lead(a, 1, p_long) over(partition by p_long order by o) as lead_p
from vector_ptf_part_only_col order by p_long, o;

select p1, p2, o, a,
  lag(p1, 1, a) over(partition by p1, p2 order by o) as lag_p,
  lead(p1, 1, a) over(partition by p1, p2 order by o) as lead_p
from vector_ptf_part_only_lead_lag order by p1, o;

select p1, p2, o,
  lag(p1, 1, p2) over(partition by p1, p2 order by o) as lag_p,
  lead(p1, 1, p2) over(partition by p1, p2 order by o) as lead_p
from vector_ptf_part_only_lead_lag order by p1, o;

select p_long, o, a,
  sum(p_long) over(partition by p_long order by o rows between unbounded preceding and current row) as s,
  lag(a, 1, 0) over(partition by p_long order by o) as lag_a
from vector_ptf_part_only_col order by p_long, o;

select p_long, o, a,
  sum(p_long) over(partition by p_long order by o) as s,
  lag(a, 1, p_long) over(partition by p_long order by o) as lag_p
from vector_ptf_part_only_col order by p_long, o;

select p_pure, o_pure, p_grp, o_grp, p_buf, o_buf,
  first_value(p_pure) over(partition by p_pure order by o_pure) as pure_s,
  ntile(p_grp) over(partition by p_grp order by o_grp) as grp_s,
  sum(p_buf) over(partition by p_buf order by o_buf) as buf_s
from vector_ptf_evaluator_kinds
order by p_pure, o_pure, p_grp, o_grp, p_buf, o_buf;
