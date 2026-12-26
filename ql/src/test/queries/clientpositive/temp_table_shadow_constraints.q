-- HIVE-30354: a temporary table shadowing a permanent table must not
-- inherit the permanent table's constraints
create table t_shadow(a string, b bigint not null) stored as orc;
create temporary table t_shadow(a string, b bigint) stored as orc;
insert into t_shadow values ('x', null);
select a, b from t_shadow;
drop table t_shadow;
insert into t_shadow values ('y', 1);
select a, b from t_shadow;
drop table t_shadow;
