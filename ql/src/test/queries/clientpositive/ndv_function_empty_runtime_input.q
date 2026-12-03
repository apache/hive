--! qt:dataset:src

-- HIVE-29625: reoptimization records the empty filter's zero rows. Its hash projection must
-- keep NDV 0, so the empty branch does not discard the UNION's known NDV of 1.
-- Without the DISTRIBUTE BY, the reoptimized plan does not reuse the filter's runtime row count.

explain reoptimization
select h, count(*)
from (
  select h
  from (
    select hash(key) as h from src where value = '__ndv_empty_input__'
    distribute by h
  ) e
  union all
  select 7 as h from src
) u
group by h;
