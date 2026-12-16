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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hive.metastore.directsql;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy;
import org.apache.hadoop.hive.metastore.metastore.FilterForPushDown;

/**
 * SQL predicate compiled from a partition filter. A null {@link #filter} means the tree could not
 * be pushed down. Joins stay aligned with partition columns; {@link #getJoinClauses()} skips empty
 * slots when the SQL text is built.
 */
public class SqlFilterForPushDown implements FilterForPushDown<List<Object>> {
  private final List<Object> params = new ArrayList<>();
  private final List<String> joins = new ArrayList<>();
  private String filter;
  /** Why {@link #filter} stayed null. Empty when the filter was pushed down. */
  private String error;
  private final TableName tableName;

  public SqlFilterForPushDown(TableName tableName) {
    this.tableName = tableName;
  }

  @Override
  public List<Object> getParams() {
    return params;
  }

  public List<String> getJoins() {
    return joins;
  }

  @Override
  public String getFilter() {
    return filter;
  }

  @Override
  public TableName getTableName() {
    return tableName;
  }

  public void setFilter(String filter) {
    this.filter = filter;
  }

  public static SqlFilterForPushDown eval(Table table,
      PartitionExprRequestPolicy.PreparedFilter preparedFilter,
      String defaultPartName, Configuration configuration) {
    TableName tableName = new TableName(table.getCatName(), table.getDbName(), table.getTableName());
    String defaultPartitionName = StringUtils.isEmpty(defaultPartName) ?
        MetastoreConf.getVar(configuration, MetastoreConf.ConfVars.DEFAULTPARTITIONNAME) : defaultPartName;
    try {
      // Leave null join slots in place. getPartitionNamesViaSql addresses them by column index.
      // Use the same schema as the direct-SQL query these joins are spliced into.
      return PartitionFilterGenerator.generateSqlFilter(tableName, table.getPartitionKeys(),
          preparedFilter.tree(), defaultPartitionName, MetaStoreDirectSql.mappedSchema());
    } catch (MetaException e) {
      SqlFilterForPushDown failed = new SqlFilterForPushDown(tableName);
      failed.error = e.getMessage();
      return failed;
    }
  }

  @Override
  public String getError() {
    return error;
  }

  public void setError(String error) {
    this.error = error;
  }

  @Override
  public boolean canPushDown() {
    return filter != null;
  }

  public String getName() {
    return "sql";
  }

  public String getJoinClauses() {
    return joins.stream().filter(StringUtils::isNotEmpty).collect(Collectors.joining(" "));
  }
}
