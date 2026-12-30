--! qt:dataset:src
-- HIVE-30341: by-name reference to a duplicate column exposed by the FROM
-- subquery of a multi-insert must be rejected under CBO, not silently bound
-- to the first candidate.
create table ambiguous_multi_insert_dest1 (x string, y int);
create table ambiguous_multi_insert_dest2 (x string, y int);
from (select key, value as key from src) s
insert into table ambiguous_multi_insert_dest1 select s.key, 1
insert into table ambiguous_multi_insert_dest2 select s.key, 2;
