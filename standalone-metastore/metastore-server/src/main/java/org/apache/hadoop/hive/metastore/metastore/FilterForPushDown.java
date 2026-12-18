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

import java.util.List;

import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.directsql.SqlFilterForPushDown;

public interface FilterForPushDown<Params> {
  String getFilter() throws MetaException;

  Params getParams();

  boolean canPushDown();

  TableName getTableName();

  String getError();

  String getName();

  @SuppressWarnings("rawtypes")
  static SqlFilterForPushDown getSqlFilter(List<FilterForPushDown> filters) {
    List<FilterForPushDown> sqlFilters =
        filters.stream().filter(SqlFilterForPushDown.class::isInstance).toList();
    if (!sqlFilters.isEmpty()) {
      return (SqlFilterForPushDown) sqlFilters.getFirst();
    }
    return null;
  }

  @SuppressWarnings("rawtypes")
  static JdoFilterForPushDown getJdoFilter(List<FilterForPushDown> filters) {
    List<FilterForPushDown> jdoFilters =
        filters.stream().filter(JdoFilterForPushDown.class::isInstance).toList();
    if (!jdoFilters.isEmpty()) {
      return (JdoFilterForPushDown) jdoFilters.getFirst();
    }
    return null;
  }
}
