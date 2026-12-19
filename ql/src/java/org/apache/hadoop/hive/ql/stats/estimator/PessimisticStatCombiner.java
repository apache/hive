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

package org.apache.hadoop.hive.ql.stats.estimator;

import java.util.Optional;

import org.apache.hadoop.hive.ql.plan.ColStatistics;
import org.apache.hadoop.hive.ql.stats.StatsUtils;

/**
 * Combines {@link ColStatistics} objects to provide the most pessimistic estimate.
 * <p>
 * The inputs are the possible results of one expression, such as the branches of a CASE, so the NDV of the
 * expression is at most the sum of their NDVs. {@link StatsUtils#getColStatisticsFromExpression} caps it at
 * the row count.
 */
public class PessimisticStatCombiner {

  private boolean inited;
  private ColStatistics result;

  public void add(ColStatistics stat) {
    if (!inited) {
      inited = true;
      result = stat.clone();
      result.setRange(null);
      result.setIsEstimated(true);
      return;
    }
    if (stat.getAvgColLen() > result.getAvgColLen()) {
      result.setAvgColLen(stat.getAvgColLen());
    }
    result.setCountDistint(StatsUtils.sumOrUnknown(result.getCountDistint(), stat.getCountDistint()));
    result.setNumNulls(StatsUtils.maxOrUnknown(result.getNumNulls(), stat.getNumNulls()));
    result.setNumTrues(StatsUtils.maxOrUnknown(result.getNumTrues(), stat.getNumTrues()));
    result.setNumFalses(StatsUtils.maxOrUnknown(result.getNumFalses(), stat.getNumFalses()));
    if (stat.isFilteredColumn()) {
      result.setFilterColumn();
    }
  }
  public Optional<ColStatistics> getResult() {
    return Optional.of(result);

  }
}
