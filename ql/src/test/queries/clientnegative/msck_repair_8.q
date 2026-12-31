DROP TABLE IF EXISTS repairtable;

CREATE TABLE repairtable(col STRING) PARTITIONED BY (p1 STRING);

MSCK REPAIR TABLE hive.default.repairtable.p1;