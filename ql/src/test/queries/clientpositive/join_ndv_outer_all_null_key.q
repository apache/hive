--! qt:dataset:src

-- A left join keeps every left row, so the left key keeps its NDV when the right key is all NULL.
create table join_ndv_null_key stored as orc as select cast(null as boolean) as b from src;
create table join_ndv_val_key stored as orc as select (cast(key as int) > 250) as b, value from src;

explain select v.b, count(*)
from join_ndv_val_key v left join join_ndv_null_key n on v.b = n.b
group by v.b;
select v.b, count(*)
from join_ndv_val_key v left join join_ndv_null_key n on v.b = n.b
group by v.b order by v.b;

explain select s.b, s.value from
(select v.b, v.value from join_ndv_val_key v left join join_ndv_null_key n on v.b = n.b limit 1000) s
where s.b <=> true;
select count(*) from
(select v.b, v.value from join_ndv_val_key v left join join_ndv_null_key n on v.b = n.b limit 1000) s
where s.b <=> true;
