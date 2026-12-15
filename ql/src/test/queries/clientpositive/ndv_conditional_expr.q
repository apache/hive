-- HIVE-29368: NDV of CASE, IF and COALESCE results. Each output value comes from one of the possible
-- results, so the NDV is the sum of their NDVs, capped at the input row count. A NULL constant adds no value,
-- and an unknown NDV makes the result unknown. Unless stated otherwise, the tests check the
-- "Statistics: Num rows" of the Group By Operators that group on the expression.

CREATE TABLE t (cond INT, c2 STRING, c100 STRING, b BINARY);
ALTER TABLE t UPDATE STATISTICS SET('numRows'='10000','rawDataSize'='1000000');
ALTER TABLE t UPDATE STATISTICS FOR COLUMN cond SET('numDVs'='10','numNulls'='0');
ALTER TABLE t UPDATE STATISTICS FOR COLUMN c2 SET('numDVs'='2','numNulls'='100','avgColLen'='5','maxColLen'='10');
ALTER TABLE t UPDATE STATISTICS FOR COLUMN c100 SET('numDVs'='100','numNulls'='0','avgColLen'='5','maxColLen'='10');
ALTER TABLE t UPDATE STATISTICS FOR COLUMN b SET('numNulls'='0','avgColLen'='5','maxColLen'='10');

-- three constants: 3 groups
EXPLAIN SELECT x, count(*) FROM (
  SELECT CASE WHEN cond = 1 THEN 'A' WHEN cond = 2 THEN 'B' ELSE 'C' END AS x FROM t) s GROUP BY x;

-- a NULL branch adds no value, only the NULL group: 2 + 1 groups
EXPLAIN SELECT x, count(*) FROM (
  SELECT CASE WHEN cond = 1 THEN NULL WHEN cond = 2 THEN 'A' ELSE 'B' END AS x FROM t) s GROUP BY x;

-- IF: 2 groups
EXPLAIN SELECT x, count(*) FROM (SELECT IF(cond = 1, 'Y', 'N') AS x FROM t) s GROUP BY x;

-- column and constant branches: 2 + 100 + 1, plus the NULL group of c2
EXPLAIN SELECT x, count(*) FROM (
  SELECT CASE WHEN cond = 1 THEN c2 WHEN cond = 2 THEN c100 ELSE 'A' END AS x FROM t) s GROUP BY x;

-- COALESCE: 2 + 100, plus the NULL group of c2
EXPLAIN SELECT x, count(*) FROM (SELECT COALESCE(c2, c100) AS x FROM t) s GROUP BY x;

-- the binary column has no NDV, so the NDV is unknown and the GROUP BY estimate falls back to half the rows
EXPLAIN SELECT x, count(*) FROM (
  SELECT CASE WHEN cond = 1 THEN b ELSE CAST('x' AS BINARY) END AS x FROM t) s GROUP BY x;

-- 100 + 100 + 100 + 1 exceeds the 200 input rows, so the NDV is capped at 200
CREATE TABLE t_small (cond INT, c100a STRING, c100b STRING, c100c STRING);
ALTER TABLE t_small UPDATE STATISTICS SET('numRows'='200','rawDataSize'='20000');
ALTER TABLE t_small UPDATE STATISTICS FOR COLUMN cond SET('numDVs'='10','numNulls'='0');
ALTER TABLE t_small UPDATE STATISTICS FOR COLUMN c100a SET('numDVs'='100','numNulls'='0','avgColLen'='5','maxColLen'='10');
ALTER TABLE t_small UPDATE STATISTICS FOR COLUMN c100b SET('numDVs'='100','numNulls'='0','avgColLen'='5','maxColLen'='10');
ALTER TABLE t_small UPDATE STATISTICS FOR COLUMN c100c SET('numDVs'='100','numNulls'='0','avgColLen'='5','maxColLen'='10');

EXPLAIN SELECT x, count(*) FROM (
  SELECT CASE WHEN cond = 1 THEN c100a WHEN cond = 2 THEN c100b WHEN cond = 3 THEN c100c ELSE 'A' END AS x
  FROM t_small) s GROUP BY x;

-- The ticket's failure: estimated at 1 row, the GROUP BY on the three-way CASE fits the 300-byte broadcast
-- limit (no LLAP oversubscription) and becomes the small side of a Map Join; at 3 rows it does not fit.
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask.size=300;
SET hive.llap.mapjoin.memory.oversubscribe.factor=0;
CREATE TABLE facts (category INT, wide_data STRING);
ALTER TABLE facts UPDATE STATISTICS SET('numRows'='10000000','rawDataSize'='5000000000');
ALTER TABLE facts UPDATE STATISTICS FOR COLUMN category SET('numDVs'='100','numNulls'='0');
ALTER TABLE facts UPDATE STATISTICS FOR COLUMN wide_data SET('numDVs'='5000000','numNulls'='0','avgColLen'='500.0','maxColLen'='600');
CREATE TABLE dim (code STRING, attr STRING);
ALTER TABLE dim UPDATE STATISTICS SET('numRows'='1000000','rawDataSize'='100000000');
ALTER TABLE dim UPDATE STATISTICS FOR COLUMN code SET('numDVs'='1000000','numNulls'='0','avgColLen'='50.0','maxColLen'='100');
ALTER TABLE dim UPDATE STATISTICS FOR COLUMN attr SET('numDVs'='1000000','numNulls'='0','avgColLen'='50.0','maxColLen'='100');

EXPLAIN SELECT agg.code, agg.sample, d.attr FROM (
  SELECT CASE WHEN category < 10 THEN 'K0' WHEN category < 20 THEN 'K1' ELSE 'K2' END AS code, max(wide_data) AS sample
  FROM facts GROUP BY CASE WHEN category < 10 THEN 'K0' WHEN category < 20 THEN 'K1' ELSE 'K2' END) agg
JOIN dim d ON agg.code = d.code;
