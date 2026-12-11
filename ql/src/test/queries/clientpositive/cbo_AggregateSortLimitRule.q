CREATE TABLE person (id INTEGER, country STRING);
SET hive.default.nulls.last=false;
EXPLAIN CBO SELECT country, count(1) FROM person GROUP BY country LIMIT 5;
SET hive.default.nulls.last=true;
EXPLAIN CBO SELECT country, count(1) FROM person GROUP BY country LIMIT 5;

CREATE TABLE cbo_repro (id INT, name STRING, city STRING) STORED AS ORC;
EXPLAIN CBO SELECT city, COUNT(*) AS c FROM cbo_repro GROUP BY city LIMIT 100;
EXPLAIN CBO SELECT name, COUNT(*) AS c FROM cbo_repro GROUP BY name LIMIT 100;
EXPLAIN CBO SELECT name, city, COUNT(*) AS c FROM cbo_repro GROUP BY name, city LIMIT 100;
