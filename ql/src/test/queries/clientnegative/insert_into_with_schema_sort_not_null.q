-- HIVE-19255: a column the INSERT column list omits gets NULL after the sort, and its NOT NULL constraint is checked
create table iwsn_src (a int, b string);
insert into iwsn_src values (1, 'one'), (2, 'two');
create table iwsn_t (s string NOT NULL enforced, n int);
insert into iwsn_t (n) select a from iwsn_src order by a limit 1;
