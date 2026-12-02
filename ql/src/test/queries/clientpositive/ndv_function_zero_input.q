--! qt:dataset:src

-- HIVE-29625: a zero input NDV does not bound a function's NDV; concat_ws skips the all-NULL a
-- and returns b's values, so the group-by estimate must not collapse to 1 row.

create table t (a string, b string);
insert into t select cast(null as string), key from src;
alter table t update statistics for column a set ('numDVs'='0');

explain select concat_ws(',', a, b), count(*) from t group by concat_ws(',', a, b);
select count(distinct concat_ws(',', a, b)) from t;
