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

# Hive Multi-Catalog and Iceberg Metadata Table Reference Guide

## 1. Background

Hive already supports maintaining multiple catalogs in a single Hive Metastore:

- Default Hive catalog: `hive`;
- Local Hive catalogs created with `CREATE CATALOG ... LOCATION ...`, of type `hive`, with their own local warehouses;
- External catalogs created with `CREATE EXTERNAL CATALOG ...`, including external Hive catalogs and JDBC catalogs.

Before this change, Iceberg's `HiveCatalog` always accessed HMS using
`metastore.catalog.default` from the session/conf (usually `hive`) and did not pass
the name of the Hive catalog that owns the table to Iceberg operations. Consequently,
creating Iceberg tables in a newly created local Hive catalog resulted in the
following problems:

- During table creation, Iceberg looked for the database or table in the default `hive` catalog and reported errors such as `NoSuchNamespaceException`;
- Writes, queries, ALTER operations, statistics tasks, and HMS locks could target the default `hive` catalog, or fail with errors such as `Tables cannot be moved between catalogs` and `Alter table in REMOTE database is not allowed`;
- The three-part `catalog.db.table` form conflicted with Iceberg's `db.table.metadataRef` form. For example, `local_cat.testdb.test.FILES` could not express both a cross-catalog reference and a metadata table reference.

In addition, Hive's existing Iceberg metadata table and branch references mainly used three-part names:

```sql
SELECT * FROM db.table.FILES;
SELECT * FROM db.table.branch_branch_x;
```

After `catalog.db.table` was introduced, three-part names could no longer unambiguously distinguish a catalog from a metadata reference. This change adds four-part references and completes the Iceberg catalog binding for local Hive catalogs.

## 2. Objectives

1. Allow Iceberg tables to be created, written, queried, altered, and dropped in newly created local Hive catalogs.
2. Add unambiguous four-part Iceberg metadata table, branch, and tag references: `catalog.database.table.metadataRef`.
3. Preserve compatibility with two-part and three-part names:
   - `db.table`: current catalog;
   - `catalog.db.table`: explicit catalog;
   - `db.table.metadataRef`: Iceberg metadata reference under the current catalog.
4. Ensure that same-named tables in different catalogs are not confused in read caches, scan optimization, DDL, statistics tasks, and locks.
5. Do not affect the existing behavior of external Iceberg catalogs such as REST and Hadoop, and do not change the semantics of external Hive/JDBC catalogs.

## 3. Table Name and Metadata Reference Semantics

### 3.1 Resolution Rules

| Parts | Form | Resolution |
|---|---|---|
| 1 | `table` | Current catalog, current database |
| 2 | `db.table` | Current catalog, specified database/table |
| 3 (third part is not a metadata ref) | `catalog.db.table` | Explicit catalog, database, table |
| 3 (third part is a metadata ref) | `db.table.metadataRef` | Current catalog, database, table, metadata ref |
| 4 | `catalog.db.table.metadataRef` | Explicit catalog, database, table, metadata ref |

The four-part form is always interpreted as `catalog.database.table.metadataRef` and no longer conflicts with `catalog.db.table`.

### 3.2 Supported Metadata References

The following names are treated as Iceberg metadata references when they appear as the last part of a three-part or four-part name, using case-insensitive matching:

- Metadata tables: `entries`, `files`, `data_files`, `delete_files`, `history`, `metadata_log_entries`, `snapshots`, `refs`, `manifests`, `partitions`, `all_data_files`, `all_delete_files`, `all_files`, `all_manifests`, `all_entries`, `position_deletes`;
- Branch/tag references: names beginning with `branch_` or `tag_`.

This set is used at the syntax layer to remove ambiguity between catalogs and metadata references; the final queryable metadata table is still validated by the Iceberg handler.

Hive's branch/tag query syntax follows the existing convention:

- If an Iceberg branch is named `branch_x`, its query reference is written as `branch_branch_x`;
- If an Iceberg tag is named `tag_x`, its query reference is written as `tag_tag_x`.

For example:

```sql
-- Create an Iceberg branch named branch_x
ALTER TABLE local_ice_cat.testdb.test CREATE BRANCH branch_x;

-- Four-part syntax: catalog.database.table.branch_branch_x
SELECT * FROM local_ice_cat.testdb.test.branch_branch_x;
```

### 3.3 Three-Part Ambiguity

If the third part of a three-part name matches a metadata reference, it is interpreted first as `db.table.metadataRef` under the current catalog, not as `catalog.db.table`. Therefore, if a non-current catalog actually contains an ordinary table named `FILES`, `SNAPSHOTS`, or `branch_x`, it cannot be accessed with the three-part form `other_cat.db.FILES`, because that form is recognized as:

```text
current_catalog . db=other_cat . table=db . metadataRef=FILES
```

To access such special table names, switch the catalog first and then use two-part syntax:

```sql
SET CATALOG other_cat;
SELECT * FROM db.FILES;
```

The four-part form has no such ambiguity; however, its fourth part is always a metadata reference and cannot be used to represent an ordinary table named `FILES`.

## 4. Usage Examples

### 4.1 Create an Iceberg Table in a Local Hive Catalog

```sql
CREATE CATALOG local_ice_cat LOCATION '/tmp/local_ice_cat';
CREATE DATABASE local_ice_cat.testdb;

CREATE TABLE local_ice_cat.testdb.test (id INT)
STORED BY ICEBERG
STORED AS PARQUET
TBLPROPERTIES ('format-version'='2');

INSERT INTO local_ice_cat.testdb.test VALUES (1);
SELECT * FROM local_ice_cat.testdb.test;
```

`local_ice_cat` is a local Hive catalog, still of type `hive`, and does not require the `EXTERNAL` keyword when created. External Hive catalogs and JDBC catalogs still use `CREATE EXTERNAL CATALOG`.

### 4.2 Query Iceberg Metadata Tables with Four-Part Syntax

```sql
-- Explicitly specify the catalog and metadata table
SELECT record_count FROM local_ice_cat.testdb.test.FILES;

-- The default Hive catalog can also be specified explicitly
SELECT record_count FROM hive.testdb.test.FILES;
```

### 4.3 Three-Part Metadata Table Under the Current Catalog

```sql
SET CATALOG local_ice_cat;

-- Equivalent to local_ice_cat.testdb.test.FILES
SELECT record_count FROM testdb.test.FILES;

-- Consistent with two-part queries for ordinary tables
SELECT id FROM testdb.test;
```

### 4.4 Cross-Catalog References and Same-Name Table Isolation

When the current catalog is `local_ice_cat`, the `hive` catalog can still be referenced explicitly:

```sql
SET CATALOG local_ice_cat;

SELECT id FROM hive.testdb.test;
SELECT record_count FROM hive.testdb.test.FILES;
```

Even when `local_ice_cat.testdb.test` and `hive.testdb.test` have the same name, Iceberg read caches, scan optimization, DDL, and commit paths are isolated by catalog and do not treat them as the same table.

### 4.5 Iceberg DDL in a Local Catalog

```sql
ALTER TABLE local_ice_cat.testdb.test SET TBLPROPERTIES ('note'='local');
ALTER TABLE local_ice_cat.testdb.test CREATE BRANCH branch_x;
SELECT * FROM local_ice_cat.testdb.test.branch_branch_x;
```

## 5. Implementation Details

### 5.1 Name Resolution and SQL Rewriting

- `storage-api/.../common/TableName.java`
  - Supports names with one to four parts;
  - Adds `isTableMetaRef` to uniformly recognize metadata tables and branch/tag references;
  - For three-part names, selects `catalog.db.table` or `db.table.metaRef` based on whether the third part is a metadata reference;
  - Always interprets four-part names as `catalog.db.table.metaRef`.
- `parser/.../FromClauseParser.g`
  - `tableName` supports the four-part `catalog.db.table.metaRef` form and uses a syntactic predicate to avoid conflicts with existing three-part forms.
- QL-side name propagation:
  - `HiveTableName`, `BaseSemanticAnalyzer`, `CalcitePlanner`, `ASTBuilder`, `UnparseTranslator`, `LineageInfo`, `HiveUtils`, `TableDesc`, and related components support and preserve `catalog`/`metadataRef`;
  - When CBO rewrites SQL, cross-catalog four-part references preserve the catalog and do not degrade into three-part references for the current catalog.

### 5.2 Hive Catalog Binding for Iceberg HiveCatalog

- `HiveCatalog` exposes `metastore.catalog.default` as a configurable Iceberg catalog property and sets it in a private Hadoop configuration without modifying the global session configuration.
- `Catalogs.loadCatalog(conf, catalogName, hiveCatalogName)` injects the table's Hive catalog when constructing a `HiveCatalog`; non-HiveCatalog implementations (REST/Hadoop/custom) do not receive this Hive catalog binding.
- `IcebergTableProperties` derives a temporary Hive catalog binding from HMS `Table.catName`. This binding is filtered out of the actual Iceberg table properties and is not persisted as an Iceberg table property.
- `CachedClientPool` and `MetastoreLock` use the bound Hive catalog, so `HL_CATALOG` on HMS locks during local-catalog writes and commits also points to the corresponding local catalog.
- `IcebergTableUtil`, `HiveMetaStoreUtils`, `Utilities.getTableDesc`, and `PlanUtils` propagate the table's Hive catalog into compilation, SerDe, task configuration, and commit stages.

### 5.3 Operations That Preserve Catalog Semantics

- `AbstractAlterTableDesc` / `AbstractAlterTableOperation` / `AlterTableUtils` pass and use catalog, database, and table in the ALTER TABLE path instead of falling back to the default catalog;
- `AlterTableSnapshotRefOperation` and `AlterTableExecuteOperation` support creating, deleting, and replacing branches/tags and executing Iceberg table-level operations in local Hive catalogs;
- `Hive.alterPartitions` adds an overload with an explicit catalog;
- `ColStatsProcessor` uses the table's catalog when updating column statistics state;
- `SharedWorkOptimizer` adds catalog comparison when comparing TableScans to avoid incorrectly merging same-named tables from different catalogs;
- `IcebergTableUtil`'s query-level table cache key includes the Hive catalog to prevent same-named tables from contaminating each other, while retaining the key required by the commit side for table-name lookups.

## 6. Compatibility and Boundaries

- The default `hive` catalog and existing two-part and three-part queries remain compatible.
- External Iceberg catalogs such as REST and Hadoop are still resolved using the existing `iceberg.catalog.*` configuration and are unaffected by this Hive catalog binding.
- The creation and usage rules for external Hive catalogs and JDBC catalogs are unchanged:
  - Local Hive catalog: `CREATE CATALOG ... LOCATION ...`, type `hive`;
  - External Hive catalog: `CREATE EXTERNAL CATALOG ...`, type `hive`;
  - JDBC catalog: `CREATE EXTERNAL CATALOG ...`, type `jdbc`, and read-only.
- Metadata references take precedence over catalog interpretation in three-part names; for special table names, follow Section 3.3.

## 7. Regression Tests

### 7.1 New QTest

Added `iceberg/iceberg-handler/src/test/queries/positive/iceberg_local_hive_catalog.q`, covering:

- Creating and writing an Iceberg table in a newly created local Hive catalog;
- Four-part `catalog.db.table.FILES` queries;
- Four-part branch queries;
- Three-part `db.table.FILES` queries after `SET CATALOG local_ice_cat`;
- Explicit four-part references to the `hive` catalog when the current catalog is a local catalog;
- JOIN isolation for same-named tables in a local catalog and the default `hive` catalog;
- `ALTER TABLE ... SET TBLPROPERTIES` and `CREATE BRANCH` in a local catalog;
- Cleanup of tables and catalogs.

### 7.2 Tests Performed

- `TestTableName`: passed;
- `TestCatalogs`, `TestCachedClientPool`, `TestHiveCommitLocks`: passed;
- `TestHiveIcebergStorageHandlerWithMultipleCatalogs`: passed;
- `TestHiveIcebergBranchOperation`, `TestHiveIcebergCTAS`, `TestHiveIcebergMigration`: passed;
- Targeted QL tests (`TestSemanticAnalyzer`, `TestCatalogNamePropagation`, `TestSharedWorkOptimizer`, `TestStatsTaskCatalog`): passed;
- Iceberg QTests:
  - `iceberg_local_hive_catalog.q`
  - `iceberg_metadata_table.q`
  - `iceberg_metadata_table_alias.q`
  - `describe_iceberg_metadata_tables.q`
  All passed;
- `catalog.q` in `TestMiniLlapCliDriver`: passed;
- Checkstyle/Spotless checks for modified modules: 0 violations;
- `git diff --check`: passed.
