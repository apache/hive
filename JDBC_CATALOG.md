<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to you under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Hive JDBC Catalog (MySQL) Design and Usage Guide

Hive can query MySQL tables through `JdbcStorageHandler` by defining them as external tables, but each table requires manually creating an external table and specifying column names, column types, and connection details. Tables added or columns changed on the MySQL side are not automatically reflected in Hive.

A JDBC catalog solves this problem: one catalog represents one MySQL instance, and Hive queries its tables directly with `catalog.db.tbl`. Database, table, and column metadata are read from MySQL on demand and are not stored in the Hive Metastore. The reference implementation is StarRocks' JDBC catalog.

This document covers the requirements, implementation approach, usage, known issues, and future improvements.

## 1. Requirements

- One catalog maps to one MySQL instance, and Hive can query its tables directly with `catalog.db.tbl`.
- Database, table, and column metadata are read from MySQL on demand and are not stored in the Hive Metastore.
- Query execution reuses the existing JDBC external table path.

## 2. Implementation Approach

Databases and tables exposed through a JDBC catalog are compile-time "virtual objects": their metadata is fetched from MySQL during compilation, and execution reads data through the existing JDBC external table path.

| Area | Approach | Code location |
|---|---|---|
| Define a catalog | `CREATE EXTERNAL CATALOG ... PROPERTIES('type'='jdbc', ...)`; the definition is stored in the Metastore | `CatalogUtil`, `CreateCatalogAnalyzer` |
| Read MySQL metadata | Connect to MySQL, list databases, tables, and columns, and map MySQL types to Hive types | `JdbcCatalog` (interface), `JdbcCatalogClient` |
| Compile-time routing | When the current catalog or the catalog in the table name is of type JDBC, fetch databases, tables, and columns directly from MySQL | `Hive.getDatabase`, `Hive.getTable`, `Hive.getTablesByType` |
| Build virtual tables | Build a table object with the structure of a JDBC external table, including `JdbcStorageHandler` and connection properties | `Hive.buildJdbcTable` |
| Three-part table names | Parse `a.b.c` in queries as `catalog.db.table` | `CalcitePlanner.getTableObjectByName` |
| Read-only protection | Reject write operations at the common statement-analysis entry point | `BaseSemanticAnalyzer.analyze` |

### 2.1 Module Dependencies

`jdbc-handler` depends on `ql`; the reverse dependency is not allowed. Therefore, the `JdbcCatalog` interface is defined in `ql`, while the implementation `JdbcCatalogClient` is in `jdbc-handler` and is loaded by class name from `Hive`.

### 2.2 Table Name Resolution Rules

For statements that support three-part table names (including DDL such as `CREATE TABLE`), `a.b.c` is parsed as follows:

- When the third component starts with `branch_` or `tag_`, it is parsed as `database.table.metadataRef` (for example, an Iceberg branch).
- Otherwise, it is parsed as `catalog.database.table`.

Therefore, even when the current catalog is a JDBC catalog, another catalog can be explicitly selected as the target, for example `CREATE TABLE hive.testdb.t (...)`.

### 2.3 Mapping MySQL Databases

A MySQL database maps to a Hive database and is passed to the JDBC storage handler through the `hive.sql.catalog` property.

### 2.4 Read-Only Protection

For statements whose catalog-level write target cannot be resolved, read-only protection defaults to treating the statement as a write and only allows statement types that are explicitly read-only:

- `SELECT`
- `SHOW`, `DESC`, `EXPLAIN`
- Switching the catalog or database
- Catalog management (`CREATE`, `DROP`, `ALTER CATALOG`)
- Transaction control statements

This ensures that newly added statement types are rejected by default. The analyzer for `ANALYZE TABLE` (`ColumnStatsSemanticAnalyzer`) bypasses the common entry point and has separate enforcement.

Protection is evaluated after semantic analysis based on the actual write target. It applies in the following cases:

- The write target resolves to a JDBC catalog. When the target is the current catalog, the current catalog is a JDBC catalog.
- The statement explicitly writes to a table or database in a JDBC catalog through a three-part table name.
- A write statement does not resolve to a specific target catalog; the current catalog is checked as a fallback so new statement types are not allowed by default.

Therefore, when the current catalog is a JDBC catalog, explicitly writing to other writable catalogs, such as `CREATE TABLE hive.testdb.t (...)`, is not incorrectly rejected.

## 3. Usage

### 3.1 Prerequisites

- Use a Hive build that includes this feature.
- The MySQL JDBC driver and `hive-jdbc-handler` must be on the HiveServer2 classpath. If the driver is missing, accessing a JDBC catalog fails with `Cannot load JDBC driver class`.

### 3.2 Creating, Viewing, and Dropping a Catalog

A local (native) Hive catalog is created with `CREATE CATALOG ... LOCATION '...'` and has type `hive`. External Hive catalogs and JDBC catalogs must be created with `CREATE EXTERNAL CATALOG` and cannot specify `LOCATION`. An external Hive catalog also has type `hive`; a JDBC catalog has type `jdbc`.

```sql
CREATE EXTERNAL CATALOG mysql_cat PROPERTIES (
  'type' = 'jdbc',
  'hive.sql.database.type' = 'MYSQL',
  'hive.sql.jdbc.url' = 'jdbc:mysql://<host>:<port>',
  'hive.sql.jdbc.driver' = 'com.mysql.cj.jdbc.Driver',
  'hive.sql.dbcp.username' = '<user>',
  'hive.sql.dbcp.password' = '<password>'
);

SHOW CATALOGS;
DESC CATALOG EXTENDED mysql_cat;
DROP CATALOG mysql_cat;
```

| Property | Required | Description |
|---|---|---|
| `type` | Yes | Must be `jdbc` |
| `hive.sql.database.type` | Yes | Currently only `MYSQL` is supported |
| `hive.sql.jdbc.url` | Yes | JDBC connection URL; do not include a database name |
| `hive.sql.jdbc.driver` | Yes | JDBC driver class name |
| `hive.sql.dbcp.username`, `hive.sql.dbcp.password` | No | Connection credentials |

If a required property is missing or the database type is not `MYSQL`, `CREATE EXTERNAL CATALOG` is rejected.

### 3.3 Querying Data

Option 1: Query directly with a three-part table name without switching catalogs.

```sql
SELECT * FROM mysql_cat.testdb.example_table;
SELECT name, age
FROM mysql_cat.testdb.example_table
WHERE age > 26
ORDER BY age DESC;
```

Option 2: Switch to the catalog first, then use a two-part table name or an unqualified table name.

```sql
SET CATALOG mysql_cat;
SHOW DATABASES;
SHOW TABLES IN testdb;
DESC testdb.example_table;
USE testdb;
SELECT * FROM example_table;
SET CATALOG hive;  -- switch back to the Hive catalog
```

Hive tables and MySQL tables can be joined:

```sql
SELECT h.name, m.age
FROM default.t_people h
JOIN mysql_cat.testdb.example_table m ON h.name = m.name;
```

### 3.4 Type Mapping

| MySQL Type | Hive Type |
|---|---|
| `BIT`, `BOOLEAN` | `boolean` |
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | Same type name; unsigned values are promoted by one level, and `BIGINT UNSIGNED` maps to `decimal(20,0)` |
| `FLOAT`, `REAL` | `float` |
| `DOUBLE` | `double` |
| `DECIMAL`, `NUMERIC` | `decimal(p,s)` |
| `CHAR(n)` | `char(n)`, maximum length 255 |
| `VARCHAR`, `TEXT`, etc. | `string` |
| `DATE` | `date` |
| `DATETIME`, `TIMESTAMP` | `timestamp` |
| `TIME` | `string` |
| `BINARY`, `VARBINARY`, `BLOB` | `binary` |
| Others (such as `JSON`, `ENUM`) | `string` |

### 3.5 Read-Only Restrictions

Write operations on a JDBC catalog fail with the error `Catalog <name> is a jdbc catalog and is read-only`. Affected statements include:

- `INSERT INTO`, `INSERT OVERWRITE`
- `CREATE`, `DROP`, `TRUNCATE TABLE`
- `ALTER TABLE`, `ALTER DATABASE`, `ALTER VIEW`
- `CREATE VIEW`, `CREATE MATERIALIZED VIEW`
- `LOAD DATA`, `ANALYZE TABLE`
- `CREATE DATABASE`, `DROP DATABASE`

`UPDATE`, `DELETE`, and `MERGE` also fail, but report different errors.

Read-only restrictions are evaluated per target catalog. When the current catalog is a JDBC catalog, DDL and DML that explicitly target another writable catalog such as `hive` can still execute, for example `CREATE TABLE hive.testdb.test (id int)` and `INSERT INTO hive.testdb.test VALUES (12)`. Execution planning, automatic column statistics, and the Move/Stats phases preserve the target table's catalog.

## 4. Known Issues

| Issue | Description |
|---|---|
| Incomplete automated tests | Some unit tests exist, but not all functionality is covered, and the existing JDBC external table qtests have not been rerun |
| Plaintext password storage | The password is stored in plaintext in the Metastore catalog definition and is visible to anyone who can read that definition |
| One connection pool per thread | The `Hive` object is thread-local, so each HiveServer2 handling thread creates its own connection pool; connection count grows with the number of threads |
| No metadata cache | Every query compilation accesses MySQL to fetch database, table, and column metadata |
| No table statistics | Row counts in execution plans are estimates, so join ordering for multi-table joins may not be optimal |
| Authorization not verified | Whether Hive authorization plugins (such as Ranger) enforce policies on JDBC catalog tables has not been tested |
| Incomplete type-mapping validation | End-to-end testing only covered `bigint`, `bit`, `varchar`, `datetime`, `int`, and `date` |
| Views not verified | MySQL views appear in table listings, but reading data from views has not been tested |
| Write statements without a catalog target depend on the current catalog | When the current catalog is a JDBC catalog, statements without a catalog-level write target, such as `CREATE FUNCTION` and `LOCK TABLE`, are still rejected |

## 5. Future Improvements

1. **Expand tests**: Add unit tests for type mapping, table-name resolution, and read-only enforcement, plus a qtest suite that connects to MySQL.
2. **Support more databases**: Abstract `JdbcCatalogClient` by `hive.sql.database.type` to support PostgreSQL, Oracle, and others, and handle their two-level "catalog + schema" naming.
3. **Password management**: Support passwords through Hadoop CredentialProvider or password file references instead of storing plaintext in the Metastore.
4. **Metadata caching and shared connection pools**: Add expiring caches for database, table, and column metadata, and share connection pools across the service.
5. **Table statistics**: Read `information_schema.tables.table_rows` as a row-count estimate to improve join execution plans.
6. **Complete type mapping**: Validate `TIME`, `JSON`, `ENUM`, `SET`, unsigned types, and case-sensitive table names item by item.
7. **Support writes**: Write data to MySQL through `INSERT` or `CREATE TABLE AS SELECT`.
8. **Authorization**: Verify and improve authorization plugin enforcement for JDBC catalog tables, including column-level policies.
