--! qt:dataset:src

-- HIVE-29625: a constant NULL map-join key (verified-zero NDV) counts as one key value,
-- so the estimated key count is bounded by month(d) instead of collapsing to 1.

create table nkd (d string);
insert into nkd
select concat('2020-', lpad(cast(cast(key as int) % 12 + 1 as string), 2, '0'), '-01')
from src where cast(key as int) < 100;

set hive.auto.convert.join=true;
set hive.cbo.enable=false;

explain extended
select count(*)
from (select concat('2020-', lpad(cast(cast(key as int) % 12 + 1 as string), 2, '0'), '-01') d,
             cast(value as int) v
      from src) s
  join (select d, cast(null as int) c from nkd) n
    on month(s.d) = month(n.d) and s.v <=> n.c;
