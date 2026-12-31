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
package org.apache.hive.storage.jdbc;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;

import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.hadoop.hive.conf.Constants;
import org.apache.hadoop.hive.metastore.ColumnType;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.JdbcCatalog;
import org.apache.hadoop.hive.ql.metadata.JdbcCatalog.JdbcTable;
import org.apache.hive.storage.jdbc.conf.JdbcStorageConfigManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the schema of a MySQL data source on behalf of a JDBC catalog. Databases and tables of the
 * data source are exposed as Hive databases and tables without being stored in the metastore.
 */
public class JdbcCatalogClient implements JdbcCatalog {
  private static final Logger LOG = LoggerFactory.getLogger(JdbcCatalogClient.class);
  private static final Set<String> SYSTEM_SCHEMAS =
      Set.of("information_schema", "mysql", "performance_schema", "sys");

  private final BasicDataSource dataSource;
  private final String catalogName;

  public JdbcCatalogClient(String catalogName, Map<String, String> catalogProperties) throws HiveException {
    this.catalogName = catalogName;
    this.dataSource = createDataSource(catalogProperties);
  }

  public String getCatalogName() {
    return catalogName;
  }

  @Override
  public List<String> getDatabaseNames() throws HiveException {
    List<String> names = new ArrayList<>();
    try (Connection conn = dataSource.getConnection();
        ResultSet rs = conn.getMetaData().getCatalogs()) {
      while (rs.next()) {
        String name = rs.getString("TABLE_CAT");
        if (!isSystemSchema(name)) {
          names.add(name);
        }
      }
      return names;
    } catch (SQLException e) {
      throw new HiveException("Unable to list the databases of JDBC catalog " + catalogName, e);
    }
  }

  /**
   * Return the tables and views of a database.
   * @param tablePattern a JDBC table name pattern, or null for all tables
   */
  @Override
  public List<String> getTableNames(String dbName, String tablePattern) throws HiveException {
    List<String> names = new ArrayList<>();
    try (Connection conn = dataSource.getConnection()) {
      String database = resolveDatabase(conn, dbName);
      if (database == null) {
        return names;
      }
      try (ResultSet rs = conn.getMetaData().getTables(database, null, tablePattern, null)) {
        while (rs.next()) {
          if (isTableOrView(rs.getString("TABLE_TYPE"))) {
            names.add(rs.getString("TABLE_NAME"));
          }
        }
      }
      return names;
    } catch (SQLException e) {
      throw new HiveException("Unable to list the tables of database " + dbName + " in JDBC catalog "
          + catalogName, e);
    }
  }

  private static boolean isSystemSchema(String name) {
    return SYSTEM_SCHEMAS.contains(name.toLowerCase(Locale.ROOT));
  }

  @Override
  public JdbcTable getTable(String dbName, String tableName) throws HiveException {
    try (Connection conn = dataSource.getConnection()) {
      String database = resolveDatabase(conn, dbName);
      if (database == null) {
        return null;
      }
      String table = resolveTable(conn, database, tableName);
      if (table == null) {
        return null;
      }
      return new JdbcTable(database, table, getColumns(conn, database, table));
    } catch (SQLException e) {
      throw new HiveException("Unable to read table " + dbName + "." + tableName + " in JDBC catalog "
          + catalogName, e);
    }
  }

  // The driver treats '_' and '%' in a name as wildcards, so each match has to be verified. The
  // data source may be case sensitive while Hive lower-cases unquoted identifiers, so names are
  // matched ignoring case and the stored name is returned for use in queries.
  static String resolveTable(Connection conn, String database, String tableName)
      throws SQLException {
    // First try the exact name. Metadata pattern matching is case-sensitive on some data sources
    // (for example MySQL with lower_case_table_names=0), so a differently-cased Hive identifier
    // cannot rely on tableNamePattern returning the table.
    try (ResultSet rs = conn.getMetaData().getTables(database, null, escape(tableName), null)) {
      while (rs.next()) {
        if (isTableOrView(rs.getString("TABLE_TYPE"))
            && tableName.equals(rs.getString("TABLE_NAME"))) {
          return tableName;
        }
      }
    }

    // The driver did not find an exact match. List all tables and views in the database and resolve
    // a unique case-insensitive match. If several names differ only by case, do not guess.
    String match = null;
    try (ResultSet rs = conn.getMetaData().getTables(database, null, null, null)) {
      while (rs.next()) {
        if (!isTableOrView(rs.getString("TABLE_TYPE"))) {
          continue;
        }
        String name = rs.getString("TABLE_NAME");
        if (tableName.equals(name)) {
          return name;
        }
        if (tableName.equalsIgnoreCase(name)) {
          if (match != null && !match.equals(name)) {
            throw new SQLException("Ambiguous table name " + tableName + " in database " + database);
          }
          match = name;
        }
      }
    }
    return match;
  }

  private static boolean isTableOrView(String type) {
    return "TABLE".equalsIgnoreCase(type) || "VIEW".equalsIgnoreCase(type);
  }

  private static List<FieldSchema> getColumns(Connection conn, String database, String tableName)
      throws SQLException {
    List<FieldSchema> columns = new ArrayList<>();
    try (ResultSet rs = conn.getMetaData().getColumns(database, null, escape(tableName), null)) {
      while (rs.next()) {
        if (tableName.equals(rs.getString("TABLE_NAME"))) {
          columns.add(new FieldSchema(rs.getString("COLUMN_NAME"),
              toHiveType(rs.getInt("DATA_TYPE"), rs.getString("TYPE_NAME"), rs.getInt("COLUMN_SIZE"),
                  rs.getInt("DECIMAL_DIGITS")), null));
        }
      }
    }
    return columns;
  }

  /** Escape the wildcard characters of the JDBC metadata API in a table name. */
  private static String escape(String tableName) {
    return tableName.replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%");
  }

  /**
   * Map a MySQL column type to a Hive column type.
   * @param jdbcType the value of {@link java.sql.Types} reported by the driver
   * @param typeName the data source specific type name
   * @param size the column size
   * @param digits the number of fractional digits
   */
  static String toHiveType(int jdbcType, String typeName, int size, int digits) {
    boolean unsigned = typeName != null && typeName.toLowerCase(Locale.ROOT).contains("unsigned");
    switch (jdbcType) {
      case Types.BIT:
      case Types.BOOLEAN:
        return ColumnType.BOOLEAN_TYPE_NAME;
      case Types.TINYINT:
        return unsigned ? ColumnType.SMALLINT_TYPE_NAME : ColumnType.TINYINT_TYPE_NAME;
      case Types.SMALLINT:
        return unsigned ? ColumnType.INT_TYPE_NAME : ColumnType.SMALLINT_TYPE_NAME;
      case Types.INTEGER:
        return unsigned ? ColumnType.BIGINT_TYPE_NAME : ColumnType.INT_TYPE_NAME;
      case Types.BIGINT:
        return unsigned ? ColumnType.DECIMAL_TYPE_NAME + "(20,0)" : ColumnType.BIGINT_TYPE_NAME;
      case Types.REAL:
      case Types.FLOAT:
        return ColumnType.FLOAT_TYPE_NAME;
      case Types.DOUBLE:
        return ColumnType.DOUBLE_TYPE_NAME;
      case Types.DECIMAL:
      case Types.NUMERIC:
        int precision = Math.min(size + Math.max(-digits, 0), 38);
        return ColumnType.DECIMAL_TYPE_NAME + "(" + precision + "," + Math.max(digits, 0) + ")";
      case Types.CHAR:
        return ColumnType.CHAR_TYPE_NAME + "(" + Math.min(size, 255) + ")";
      case Types.VARCHAR:
      case Types.LONGVARCHAR:
      case Types.LONGNVARCHAR:
        return ColumnType.STRING_TYPE_NAME;
      case Types.DATE:
        return ColumnType.DATE_TYPE_NAME;
      case Types.TIME:
        return ColumnType.STRING_TYPE_NAME;
      case Types.TIMESTAMP:
        return ColumnType.TIMESTAMP_TYPE_NAME;
      case Types.BINARY:
      case Types.VARBINARY:
      case Types.LONGVARBINARY:
        return ColumnType.BINARY_TYPE_NAME;
      default:
        return ColumnType.STRING_TYPE_NAME;
    }
  }

  /**
   * Return the database name as stored by the data source, or null if the database does not exist
   * or is a system database. Hive matches database names case-insensitively while the data source
   * may store them with a different case.
   */
  private String resolveDatabase(Connection conn, String dbName) throws SQLException {
    if (isSystemSchema(dbName)) {
      return null;
    }
    try (ResultSet rs = conn.getMetaData().getCatalogs()) {
      while (rs.next()) {
        String name = rs.getString("TABLE_CAT");
        if (name.equalsIgnoreCase(dbName)) {
          return name;
        }
      }
    }
    return null;
  }

  private static BasicDataSource createDataSource(Map<String, String> properties) throws HiveException {
    try {
      BasicDataSource dataSource = new BasicDataSource();
      dataSource.setUrl(properties.get(Constants.JDBC_URL));
      dataSource.setDriverClassName(properties.get(Constants.JDBC_DRIVER));
      dataSource.setUsername(properties.get(Constants.JDBC_USERNAME));
      // The password can be given directly, or as a URI, or as a keystore entry, as for a table
      // of the JDBC storage handler.
      Properties passwordProperties = new Properties();
      properties.forEach(passwordProperties::put);
      String password = JdbcStorageConfigManager.getPasswordFromProperties(passwordProperties,
          Function.identity());
      if (password != null) {
        dataSource.setPassword(password);
      }
      dataSource.setMaxTotal(4);
      dataSource.setMaxWaitMillis(10_000);
      return dataSource;
    } catch (Exception e) {
      // The message of the cause can contain the connection URL; only the exception is carried.
      throw new HiveException("Unable to create the connection pool of a JDBC catalog", e);
    }
  }

  @Override
  public void close() {
    try {
      dataSource.close();
    } catch (SQLException e) {
      LOG.warn("Unable to close the connection pool of JDBC catalog {}", catalogName, e);
    }
  }
}
