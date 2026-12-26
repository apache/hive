set hive.vectorized.testing.reducer.batch.size=2;

-- Small inline table for RANGE peer equality on float and double order keys.
-- Ties, signed zero, NaN, and NULL are each one peer group.
DROP TABLE IF EXISTS vector_ptf_range_double_peers;
CREATE TABLE vector_ptf_range_double_peers (id int, grp int, d double, f float, v int) stored as orc;

INSERT INTO vector_ptf_range_double_peers
SELECT 1, 1, cast(1.0 as double), cast(1.0 as float), 10 UNION ALL
SELECT 2, 1, cast(1.0 as double), cast(1.0 as float), 20 UNION ALL
SELECT 3, 1, cast(1.0 as double), cast(9.0 as float), 40 UNION ALL
SELECT 4, 1, cast('0.0' as double), cast('0.0' as float), 1;
INSERT INTO vector_ptf_range_double_peers VALUES (5, 1, '-0.0', '-0.0', 2);
INSERT INTO vector_ptf_range_double_peers
SELECT 6, 1, cast('NaN' as double), cast('NaN' as float), 4 UNION ALL
SELECT 7, 1, cast('NaN' as double), cast('NaN' as float), 8 UNION ALL
SELECT 8, 1, cast(null as double), cast(null as float), 16 UNION ALL
SELECT 9, 1, cast(null as double), cast(null as float), 32 UNION ALL
SELECT 10, 1, cast(3.0 as double), cast(3.0 as float), 64 UNION ALL
SELECT 11, 2, cast(1.0 as double), cast(1.0 as float), 100 UNION ALL
SELECT 12, 3, cast(0.0 as double), cast(0.0 as float), 1 UNION ALL
SELECT 13, 3, cast(1.0 as double), cast(1.0 as float), 2 UNION ALL
SELECT 14, 3, cast(1.0 as double), cast(1.0 as float), 4 UNION ALL
SELECT 15, 3, cast(3.0 as double), cast(3.0 as float), 8;

-- VECTORIZED. batch size 2 lets a tie cross a batch boundary.
set hive.vectorized.execution.ptf.enabled=true;

explain vectorization detail
select id,
sum(v) over (partition by grp order by d range between current row and current row) as s
from vector_ptf_range_double_peers;

-- Double ties, signed zero, NaN, NULL. CURRENT ROW is the peer group.
select id, d,
sum(v) over (partition by grp order by d range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

-- Same peers under DESC.
select id, d,
sum(v) over (partition by grp order by d desc range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

-- Float order key.
select id, f,
sum(v) over (partition by grp order by f range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

select id, f,
sum(v) over (partition by grp order by f desc range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

-- Multi-column ORDER BY: vectorized path uses MultiPrimitiveValueBoundaryScanner.
-- Rows 1 and 2 stay one peer. Row 3 matches d and differs on f.
select id, d, f,
sum(v) over (partition by grp order by d, f range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

-- 1 PRECEDING hits isDistanceGreater. grp 3 has only finite keys:
-- 1.0 includes 0.0 (distance 1). 3.0 does not include 1.0.
select id, d,
sum(v) over (partition by grp order by d range between 1 preceding and current row) as s
from vector_ptf_range_double_peers
where grp = 3
order by id;

select id, f,
sum(v) over (partition by grp order by f range between 1 preceding and current row) as s
from vector_ptf_range_double_peers
where grp = 3
order by id;

-- ROW MODE. Same selects, PTF vectorization off.
set hive.vectorized.execution.ptf.enabled=false;

select id, d,
sum(v) over (partition by grp order by d range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

select id, d,
sum(v) over (partition by grp order by d desc range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

select id, f,
sum(v) over (partition by grp order by f range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

select id, f,
sum(v) over (partition by grp order by f desc range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

select id, d, f,
sum(v) over (partition by grp order by d, f range between current row and current row) as s
from vector_ptf_range_double_peers order by id;

select id, d,
sum(v) over (partition by grp order by d range between 1 preceding and current row) as s
from vector_ptf_range_double_peers
where grp = 3
order by id;

select id, f,
sum(v) over (partition by grp order by f range between 1 preceding and current row) as s
from vector_ptf_range_double_peers
where grp = 3
order by id;
