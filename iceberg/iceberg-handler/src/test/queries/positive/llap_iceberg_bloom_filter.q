-- Parquet bloom filter pruning under vectorized LLAP execution, where the filters are served from the
-- LLAP metadata cache after the first read of a file.
set hive.llap.io.enabled=true;
set hive.vectorized.execution.enabled=true;

DROP TABLE IF EXISTS llap_bloom_parquet PURGE;

CREATE EXTERNAL TABLE llap_bloom_parquet (id bigint, name string)
STORED BY ICEBERG STORED AS PARQUET
TBLPROPERTIES ('format-version'='2', 'write.parquet.bloom-filter-enabled.column.id'='true');

INSERT INTO llap_bloom_parquet VALUES
(2, 'two'), (4, 'four'), (6, 'six'), (8, 'eight'), (10, 'ten');

-- One task, so the counters below do not depend on the slots available to the cluster. RECORDS_IN_Map_1
-- shows whether the reader pruned the row group: 0 if it did, 5 if it read it and the filter dropped the rows
set tez.grouping.split-count=1;
set hive.exec.post.hooks=org.apache.hadoop.hive.ql.hooks.PostExecTezSummaryPrinter;

-- absent from the bloom filter but inside the min/max range, so only the bloom filter can prune it;
-- this first read fills the cache
SELECT count(*) FROM llap_bloom_parquet WHERE id = 5;

-- under cache.only the reader may not fall back to the file, so this answers only if the bloom filter
-- itself came from the cache
set hive.llap.io.cache.only=true;
SELECT count(*) FROM llap_bloom_parquet WHERE id = 5;
set hive.llap.io.cache.only=false;

-- a value the bloom filter does contain must survive pruning; count(*) keeps this off the fetch-task
-- path, which runs in the client JVM and would never reach the LLAP reader
SELECT count(*) FROM llap_bloom_parquet WHERE id = 6;

DROP TABLE llap_bloom_parquet PURGE;
