-- HIVE-19255: an INSERT column list maps the columns a TRANSFORM script outputs, not the script's arguments.
-- The script joins its input columns with '_', so the output shows the order in which it received them.
-- Runs on TestMiniLlapCliDriver: hive.llap.execution.mode=only on the local driver rejects script operators.

create table iwst_src (a int, b int);
insert into iwst_src values (1, 2);
create table iwst_target (s1 string, s2 string);

-- one target column for one script output column, from two arguments
insert into iwst_target (s1) select transform(a, b) using 'tr "\t" "_"' as (x string) from iwst_src;
select s1, s2 from iwst_target;

-- target columns listed in another order than the table's: s2 receives x, s1 receives y
truncate table iwst_target;
insert into iwst_target (s2, s1) select transform(a, b) using 'tr "\t" "_"' as (x string, y string) from iwst_src;
select s1, s2 from iwst_target;
