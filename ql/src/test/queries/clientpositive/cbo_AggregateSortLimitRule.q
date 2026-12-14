CREATE TABLE person (id INTEGER, country STRING, name STRING);
SET hive.default.nulls.last=false;
EXPLAIN CBO SELECT country, count(1) FROM person GROUP BY country LIMIT 5;
SET hive.default.nulls.last=true;
EXPLAIN CBO SELECT country, count(1) FROM person GROUP BY country LIMIT 5;
EXPLAIN CBO SELECT id, count(1) FROM person GROUP BY id LIMIT 5;
EXPLAIN CBO SELECT name, COUNT(*) AS c FROM person GROUP BY name LIMIT 100;
EXPLAIN CBO SELECT country, name, COUNT(*) AS c FROM person GROUP BY country, name LIMIT 100;
