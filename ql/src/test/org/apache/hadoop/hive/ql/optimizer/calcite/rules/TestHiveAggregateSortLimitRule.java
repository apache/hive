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

package org.apache.hadoop.hive.ql.optimizer.calcite.rules;

import org.apache.calcite.plan.AbstractRelOptPlanner;
import org.apache.calcite.plan.RelOptSchema;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.tools.RelBuilder;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.optimizer.calcite.RelOptHiveTable;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Collections;

import static org.apache.hadoop.hive.ql.optimizer.calcite.rules.TestRuleHelper.MyRecord;
import static org.apache.hadoop.hive.ql.optimizer.calcite.rules.TestRuleHelper.assertPlans;
import static org.apache.hadoop.hive.ql.optimizer.calcite.rules.TestRuleHelper.buildPlanner;
import static org.apache.hadoop.hive.ql.optimizer.calcite.rules.TestRuleHelper.buildRelBuilder;

@RunWith(MockitoJUnitRunner.class)
public class TestHiveAggregateSortLimitRule {

  @Mock
  private RelOptSchema schemaMock;
  @Mock
  RelOptHiveTable tableMock;
  @Mock
  Table hiveTableMDMock;

  private AbstractRelOptPlanner planner;
  private RelBuilder relBuilder;

  @Before
  public void before() {
    planner = buildPlanner(Collections.singletonList(new HiveAggregateSortLimitRule(true)));
    relBuilder = buildRelBuilder(planner, schemaMock, tableMock, hiveTableMDMock, MyRecord.class);
  }

  @Test
  public void testGroupByFirstColumn() {
    final RelNode plan = relBuilder
        .scan("t")
        .aggregate(relBuilder.groupKey("f1"), relBuilder.countStar("c"))
        .limit(0, 100)
        .build();

    String prePlan = "HiveSortLimit(fetch=[100])\n"
                   + "  HiveAggregate(group=[{0}], c=[COUNT()])\n"
                   + "    LogicalTableScan(table=[[]])\n";

    String postPlan = "HiveSortLimit(sort0=[$0], dir0=[ASC], fetch=[100])\n"
                    + "  HiveAggregate(group=[{0}], c=[COUNT()])\n"
                    + "    LogicalTableScan(table=[[]])\n";

    assertPlans(planner, plan, prePlan, postPlan);
  }

  @Test
  public void testGroupBySecondColumn() {
    final RelNode plan = relBuilder
        .scan("t")
        .aggregate(relBuilder.groupKey("f2"), relBuilder.countStar("c"))
        .limit(0, 100)
        .build();

    String prePlan = "HiveSortLimit(fetch=[100])\n"
                   + "  HiveAggregate(group=[{1}], c=[COUNT()])\n"
                   + "    LogicalTableScan(table=[[]])\n";

    String postPlan = "HiveSortLimit(sort0=[$0], dir0=[ASC], fetch=[100])\n"
                    + "  HiveAggregate(group=[{1}], c=[COUNT()])\n"
                    + "    LogicalTableScan(table=[[]])\n";

    assertPlans(planner, plan, prePlan, postPlan);
  }

  @Test
  public void testGroupByColumnOutsideAggregateOutput() {
    final RelNode plan = relBuilder
        .scan("t")
        .aggregate(relBuilder.groupKey("f3"), relBuilder.countStar("c"))
        .limit(0, 100)
        .build();

    String prePlan = "HiveSortLimit(fetch=[100])\n"
                   + "  HiveAggregate(group=[{2}], c=[COUNT()])\n"
                   + "    LogicalTableScan(table=[[]])\n";

    String postPlan = "HiveSortLimit(sort0=[$0], dir0=[ASC], fetch=[100])\n"
                    + "  HiveAggregate(group=[{2}], c=[COUNT()])\n"
                    + "    LogicalTableScan(table=[[]])\n";

    assertPlans(planner, plan, prePlan, postPlan);
  }

  @Test
  public void testMultipleGroupKeys() {
    final RelNode plan = relBuilder
        .scan("t")
        .aggregate(relBuilder.groupKey("f2", "f3"), relBuilder.countStar("c"))
        .limit(0, 100)
        .build();

    String prePlan = "HiveSortLimit(fetch=[100])\n"
                   + "  HiveAggregate(group=[{1, 2}], c=[COUNT()])\n"
                   + "    LogicalTableScan(table=[[]])\n";

    String postPlan = "HiveSortLimit(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC], fetch=[100])\n"
                    + "  HiveAggregate(group=[{1, 2}], c=[COUNT()])\n"
                    + "    LogicalTableScan(table=[[]])\n";

    assertPlans(planner, plan, prePlan, postPlan);
  }
}
