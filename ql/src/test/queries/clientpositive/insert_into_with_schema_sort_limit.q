-- HIVE-19255: with an INSERT column list, the reduce sink added for a LIMIT must sort on the same column as the
-- first one. This runs on MapReduce, where each reducer counts its LIMIT on its own; reducers of one LLAP daemon
-- share the count, which hides a mismatch.
set hive.limit.pushdown.memory.usage=0;
set mapred.reduce.tasks=3;

-- 99 rows: k = x = 1..99, y = 100 - x
create table iwsl_src (k int, x int, y int);
insert into iwsl_src select pos + 1, pos + 1, 99 - pos from (select posexplode(split(space(98), ' ')) as (pos, v)) g;
create table iwsl_t (x int, y int, k int);

-- "x" is the alias of y, so the five largest y are expected: k = 1..5
insert into iwsl_t (y, x, k) select x, y as x, k from iwsl_src distribute by k sort by x desc limit 5;
select x, y, k from iwsl_t order by k;
truncate table iwsl_t;

-- control: a column list in table order
insert into iwsl_t (x, y, k) select x, y as x, k from iwsl_src distribute by k sort by x desc limit 5;
select x, y, k from iwsl_t order by k;
