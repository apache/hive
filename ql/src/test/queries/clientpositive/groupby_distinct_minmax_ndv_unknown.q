--! qt:dataset:src

-- HIVE-29625: MAX(DISTINCT) keeps the column range [0, 498] when the NDV is unknown (-1).
-- The sorted table lets the mapper compute the aggregate, so the reducer reads its range.

create table t (ki int) clustered by (ki) sorted by (ki) into 1 buckets stored as orc;
insert into t select cast(key as int) from src;
alter table t update statistics for column ki set ('numDVs'='-1');

set hive.map.groupby.sorted=true;
set hive.vectorized.execution.enabled=false;

explain select t.ki from t left join (select max(distinct ki) as m from t) a on t.ki = a.m where a.m > 1000 or t.ki < 0;
select count(*) from t left join (select max(distinct ki) as m from t) a on t.ki = a.m where a.m > 1000 or t.ki < 0;
