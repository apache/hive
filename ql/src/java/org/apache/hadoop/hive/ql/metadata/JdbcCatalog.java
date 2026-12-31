/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.hadoop.hive.ql.metadata;

import java.util.List;

import org.apache.hadoop.hive.metastore.api.FieldSchema;

/**
 * Read access to the databases and tables of a JDBC catalog. Implementations mirror the schema of
 * the data source; nothing is stored in the metastore. The implementation is loaded by
 * {@link Hive} through the JDBC storage handler, which lives in a module that depends on this one.
 */
public interface JdbcCatalog {
  /** Return the names of the databases of the data source, excluding system databases. */
  List<String> getDatabaseNames() throws HiveException;

  /**
   * Return the tables and views of a database.
   * @param tablePattern a JDBC table name pattern, or null for all tables
   */
  List<String> getTableNames(String dbName, String tablePattern) throws HiveException;

  /**
   * Return a table of the data source, or null if it does not exist.
   * @param dbName the database name as written by the user; matched ignoring case
   * @param tableName the table name as written by the user; matched ignoring case
   */
  JdbcTable getTable(String dbName, String tableName) throws HiveException;

  /**
   * A table of the data source. The names are the ones the data source stores, which may differ in
   * case from the names the user wrote, and are the ones queries against the data source must use.
   */
  final class JdbcTable {
    private final String dbName;
    private final String tableName;
    private final List<FieldSchema> columns;

    public JdbcTable(String dbName, String tableName, List<FieldSchema> columns) {
      this.dbName = dbName;
      this.tableName = tableName;
      this.columns = List.copyOf(columns);
    }

    public String getDbName() {
      return dbName;
    }

    public String getTableName() {
      return tableName;
    }

    public List<FieldSchema> getColumns() {
      return columns;
    }
  }

  /** Release the connections of the data source. */
  void close();
}
