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

package org.apache.hadoop.hive.metastore.metastore;

import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;

public class JdoFilterForPushDown implements FilterForPushDown<Map<String, Object>> {
  // the filter builder to append to.
  private final ExpressionTree.FilterBuilder filterBuilder = new ExpressionTree.FilterBuilder(false);
  // the input map which is updated with the the parameterized values.
  // Keys are the parameter names and values are the parameter values
  private final Map<String, Object> params = new HashMap<>();

  private final TableName tableName;

  public JdoFilterForPushDown(TableName tableName) {
    this.tableName = tableName;
  }

  public static JdoFilterForPushDown evalJdoFilter(Table table,
      PartitionExprRequestPolicy.PreparedFilter preparedFilter,
      Configuration configuration) {
    TableName tableName = new TableName(table.getCatName(), table.getDbName(), table.getTableName());
    JdoFilterForPushDown jdoFilterForPushDown = new JdoFilterForPushDown(tableName);
    // A legacy expression that did not parse has a null tree. That is not pushable; the caller
    // prunes it in the Metastore instead of failing here.
    ExpressionTree tree = preparedFilter.tree();
    if (tree == null) {
      jdoFilterForPushDown.reject("Partition filter was not parsed");
      return jdoFilterForPushDown;
    }
    try {
      tree.accept(new ExpressionTree.JDOFilterGenerator(configuration, table.getPartitionKeys(),
          jdoFilterForPushDown.filterBuilder, jdoFilterForPushDown.params));
    } catch (MetaException e) {
      try {
        if (!jdoFilterForPushDown.filterBuilder.hasError()) {
          jdoFilterForPushDown.filterBuilder.setError(e.getMessage());
        }
      } catch (MetaException ex) {
        // this exception shouldn't happen
      }
    }
    return jdoFilterForPushDown;
  }

  @Override
  public boolean canPushDown() {
    return !filterBuilder.hasError();
  }

  @Override
  public String getError() {
    return filterBuilder.getErrorMessage();
  }

  private void reject(String message) {
    try {
      filterBuilder.setError(message);
    } catch (MetaException ignored) {
      // FilterBuilder only rethrows when it was created with expectNoErrors.
    }
  }

  @Override
  public TableName getTableName() {
    return tableName;
  }

  public String getName() {
    return "jdo";
  }

  @Override
  public String getFilter() throws MetaException {
    return filterBuilder.getFilter();
  }

  public Map<String, Object> getParams() {
    return params;
  }
}
