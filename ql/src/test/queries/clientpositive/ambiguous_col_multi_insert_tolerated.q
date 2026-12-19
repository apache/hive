-- HIVE-30341: duplicate column names exposed by the FROM subquery of a
-- multi-insert stay accepted under CBO when no insert clause references
-- them by name, matching HIVE-29580. Rows written are checked below.
create table ambiguous_multi_insert_tolerated_dest1 (x string, y int);
create table ambiguous_multi_insert_tolerated_dest2 (x string, y int);
from (select 'a' as c, 'b' as c, 'x' as d) s
insert into table ambiguous_multi_insert_tolerated_dest1 select s.d, 1
insert into table ambiguous_multi_insert_tolerated_dest2 select s.d, 2;
select x, y from ambiguous_multi_insert_tolerated_dest1;
select x, y from ambiguous_multi_insert_tolerated_dest2;
