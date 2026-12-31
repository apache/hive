-- HIVE-19255: an INSERT column list with each clause that sorts or distributes rows. The list maps the select
-- list to the target columns by position, after the sort, so every clause refers to the select list as written.

create table iwsc_src (a int, b string);
insert into iwsc_src values (1, 'one'), (2, 'two'), (3, 'three');
create table iwsc_t (s string, n int, extra string);

-- CLUSTER BY
insert into iwsc_t (n, s) select a, b from iwsc_src cluster by a;
select s, n, extra from iwsc_t order by n;

-- ORDER BY a select list name, with LIMIT: the two largest b are 'two' and 'three'
truncate table iwsc_t;
insert into iwsc_t (n, s) select a, b from iwsc_src order by b desc limit 2;
select s, n, extra from iwsc_t order by n;

-- multi-insert: each destination with its own column list and sort
create table iwsc_t2 (n int, s string);
truncate table iwsc_t;
from iwsc_src
insert into iwsc_t (n, s) select a, b sort by a
insert into iwsc_t2 (s) select b distribute by b sort by b;
select s, n, extra from iwsc_t order by n;
select n, s from iwsc_t2 order by s;

-- UDTF: the list maps the UDTF output columns, n gets x and s gets y
truncate table iwsc_t;
insert into iwsc_t (n, s) select inline(array(struct(a, b))) as (x, y) from iwsc_src order by x;
select s, n, extra from iwsc_t order by n;

-- lateral view: extra gets t.c and n gets a
truncate table iwsc_t;
insert into iwsc_t (extra, n) select t.c, a from iwsc_src lateral view explode(array(b)) t as c order by a;
select s, n, extra from iwsc_t order by n;

-- SELECT DISTINCT *: duplicates removed, then n gets a and s gets b
create table iwsc_dup (a int, b string);
insert into iwsc_dup values (1, 'one'), (1, 'one'), (2, 'two');
truncate table iwsc_t;
insert into iwsc_t (n, s) select distinct * from iwsc_dup order by a;
select s, n, extra from iwsc_t order by n;

-- ORDER BY a column that is not selected: the two smallest b are 'one' and 'three'
truncate table iwsc_t;
insert into iwsc_t (n) select a from iwsc_src order by b limit 2;
select s, n, extra from iwsc_t order by n;

-- the rows are sorted as ints, then converted to the string target: 9 and 10, not '10' and '100'
create table iwsc_num (a int);
insert into iwsc_num values (9), (10), (100);
create table iwsc_str (s string, n int);
insert into iwsc_str (s) select a from iwsc_num order by a limit 2;
select s, n from iwsc_str order by s;

-- GROUP BY with HAVING
truncate table iwsc_t;
insert into iwsc_t (n, s) select count(*), b from iwsc_src group by b having count(*) > 0 order by b limit 2;
select s, n, extra from iwsc_t order by s;

-- window function, ordered by its alias: row numbers in descending order of a
truncate table iwsc_t;
insert into iwsc_t (extra, n) select b, row_number() over (order by a desc) as rn from iwsc_src order by rn limit 2;
select s, n, extra from iwsc_t order by n;

-- UNION ALL source
truncate table iwsc_t;
insert into iwsc_t (n, s) select a, b from iwsc_src union all select a + 10, b from iwsc_src order by a desc limit 2;
select s, n, extra from iwsc_t order by n;

-- CTE source
truncate table iwsc_t;
with c as (select a, b from iwsc_src) insert into iwsc_t (n, s) select a, b from c order by a desc limit 2;
select s, n, extra from iwsc_t order by n;

-- LIMIT with an offset
truncate table iwsc_t;
insert into iwsc_t (n, s) select a, b from iwsc_src order by a limit 1, 1;
select s, n, extra from iwsc_t order by n;

-- DEFAULT constraint on the omitted column
create table iwsc_dflt (s string, n int, extra string default 'dflt');
insert into iwsc_dflt (n, s) select a, b from iwsc_src order by a limit 2;
select s, n, extra from iwsc_dflt order by n;

-- static and dynamic partition columns together
set hive.exec.dynamic.partition.mode=nonstrict;
create table iwsc_part (s string, n int) partitioned by (p1 string, p2 string);
insert into iwsc_part partition (p1='x', p2) (n, p2, s) select a, b, b from iwsc_src order by a limit 2;
select s, n, p1, p2 from iwsc_part order by n;

-- SELECT * and t.*
truncate table iwsc_t;
insert into iwsc_t (n, s) select * from iwsc_src order by a limit 2;
select s, n, extra from iwsc_t order by n;
truncate table iwsc_t;
insert into iwsc_t (n, s) select t.* from iwsc_src t sort by b;
select s, n, extra from iwsc_t order by n;

-- a star over a join
truncate table iwsc_t;
insert into iwsc_t (n, s, extra) select l.*, r.b from iwsc_src l join iwsc_src r on l.a = r.a order by l.a limit 2;
select s, n, extra from iwsc_t order by n;

-- the same without CBO
set hive.cbo.enable=false;
truncate table iwsc_t;
insert into iwsc_t (n, s) select * from iwsc_src order by a limit 2;
select s, n, extra from iwsc_t order by n;
truncate table iwsc_t;
insert into iwsc_t (n, s, extra) select l.*, r.b from iwsc_src l join iwsc_src r on l.a = r.a order by l.a limit 2;
select s, n, extra from iwsc_t order by n;
truncate table iwsc_str;
insert into iwsc_str (s) select a from iwsc_num order by a limit 2;
select s, n from iwsc_str order by s;
