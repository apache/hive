-- HIVE-30310: murmur hash of a BINARY value must hash only its logical length bytes
set hive.vectorized.execution.enabled=false;
set hive.mapred.mode=nonstrict;
set hive.explain.user=false;

-- The short keys 'k1', 'k2' and 'k3' are interleaved with much longer strings. cast(s as binary)
-- keeps reusing one BytesWritable whose backing array only ever grows (and is never cleared), so
-- by the time a short key is hashed again its array is longer than its logical length and its tail
-- holds stale bytes of an earlier, longer value.
create table murmur_hash_binary_src (s string) stored as textfile;
insert into table murmur_hash_binary_src values
  ('k1'),
  ('aaaaaaaaaa'),
  ('k2'),
  ('k3'),
  ('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'),
  ('k1'),
  ('k2'),
  ('cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'),
  ('k3'),
  ('k1'),
  ('k2'),
  ('k3'),
  ('k1'),
  ('k2'),
  ('k3');

-- Equal values must produce exactly one hash each.
select s, count(distinct murmur_hash(cast(s as binary))) as distinct_hashes
from murmur_hash_binary_src
group by s
order by s;

-- Equal values must also land in exactly one bucket when the table is bucketed by a BINARY column.
create table murmur_hash_binary_bucketed (b binary, s string)
clustered by (b) into 4 buckets stored as orc;
insert into table murmur_hash_binary_bucketed
select cast(s as binary), s from murmur_hash_binary_src;

select count(*) as total_rows from murmur_hash_binary_bucketed;

select s, count(distinct input__file__name) as bucket_files
from murmur_hash_binary_bucketed
group by s
order by s;
