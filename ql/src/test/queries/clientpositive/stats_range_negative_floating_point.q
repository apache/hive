--! qt:dataset:src
-- Estimated and partition column ranges of float, double and decimal columns must cover negative values.

create table range_neg stored as textfile as
select cast(key as int) - 1000 as fd, cast(key as int) - 1000 as ff, cast(key as int) - 1000 as fdec, value
from src;

-- changing the type drops the column statistics, the values stay between -1000 and -502
alter table range_neg change column fd fd double;
alter table range_neg change column ff ff float;
alter table range_neg change column fdec fdec decimal(10,2);

explain select value, count(*) from range_neg where fd < 0 group by value;
explain select value, count(*) from range_neg where fd > 0 group by value;
explain select value, count(*) from range_neg where ff < 0 group by value;
explain select value, count(*) from range_neg where fdec < 0 group by value;

create table range_neg_part (v string) partitioned by (p double) stored as orc;
insert into range_neg_part partition (p) select value, -1.5 - (cast(key as int) % 3) from src;

explain select v, count(*) from range_neg_part where p > -2.0 or v = 'val_1' group by v;

-- without a numeric partition value the range of a partition column is unknown, for integral and fractional types
create table range_default_part (v string) partitioned by (pi int, pd double) stored as orc;
insert into range_default_part partition (pi, pd) select value, cast(null as int), cast(null as double) from src;

explain select v, count(*) from range_default_part where pi > 5 or v = 'val_1' group by v;
explain select v, count(*) from range_default_part where pd > 5 or v = 'val_1' group by v;

describe formatted range_default_part pi;
describe formatted range_default_part pd;
