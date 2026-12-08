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

package org.apache.hadoop.hive.ql.session;

import java.util.Arrays;
import java.util.Optional;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConfForTest;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.plan.ExprNodeColumnDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeConstantDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeDescUtils;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDFOPEqual;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests how the conflict detection filters registered by the scans of a table are combined.
 */
public class TestSessionStateUtil {

  private static final String QUERY_ID = "test_query";
  private static final String TABLE_NAME = "default.t";

  private HiveConf conf;

  @Before
  public void setUp() {
    conf = new HiveConfForTest(getClass());
    conf.set(HiveConf.ConfVars.HIVE_QUERY_ID.varname, QUERY_ID);
    SessionState sessionState = new SessionState(conf);
    sessionState.addQueryState(QUERY_ID, new QueryState.Builder().withHiveConf(conf).build());
    SessionState.setCurrentSessionState(sessionState);
  }

  @After
  public void tearDown() {
    SessionState.detachSession();
  }

  @Test
  public void testNoConflictDetectionFilterWithoutScans() {
    assertFalse(SessionStateUtil.getConflictDetectionFilter(conf, TABLE_NAME).isPresent());
  }

  @Test
  public void testConflictDetectionFilterIsDisjunctionOfScanFilters() throws UDFArgumentException {
    ExprNodeGenericFuncDesc aEquals1 = equalsFilter(1);
    ExprNodeGenericFuncDesc aEquals2 = equalsFilter(2);

    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, aEquals1);
    assertTrue(SessionStateUtil.getConflictDetectionFilter(conf, TABLE_NAME).orElseThrow().isSame(aEquals1));

    // Scanning the table with the same filter again reads nothing more
    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, equalsFilter(1));
    assertTrue(SessionStateUtil.getConflictDetectionFilter(conf, TABLE_NAME).orElseThrow().isSame(aEquals1));

    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, aEquals2);
    ExprNodeGenericFuncDesc filter = SessionStateUtil.getConflictDetectionFilter(conf, TABLE_NAME).orElseThrow();
    assertTrue(ExprNodeDescUtils.isOr(filter));
    assertEquals(2, filter.getChildren().size());
    assertTrue(filter.isSame(ExprNodeDescUtils.disjunction(aEquals1, aEquals2)));
  }

  @Test
  public void testConflictDetectionFiltersOfDifferentTablesAreIndependent() throws UDFArgumentException {
    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, equalsFilter(1));
    SessionStateUtil.setConflictDetectionFilter(conf, "default.other", equalsFilter(2));

    assertTrue(SessionStateUtil.getConflictDetectionFilter(conf, TABLE_NAME).orElseThrow().isSame(equalsFilter(1)));
    assertTrue(SessionStateUtil.getConflictDetectionFilter(conf, "default.other").orElseThrow()
        .isSame(equalsFilter(2)));
  }

  @Test
  public void testScanOfEntireTableAfterFilteredScanDetectsConflictsAgainstEntireTable() throws UDFArgumentException {
    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, equalsFilter(1));
    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, constantTrue());

    assertEmptyConflictDetectionFilter();
  }

  @Test
  public void testScanOfEntireTableBeforeFilteredScanDetectsConflictsAgainstEntireTable() throws UDFArgumentException {
    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, constantTrue());
    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, equalsFilter(1));

    assertEmptyConflictDetectionFilter();
  }

  @Test
  public void testScanOfEntireTableOnlyDetectsConflictsAgainstEntireTable() {
    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, constantTrue());
    SessionStateUtil.setConflictDetectionFilter(conf, TABLE_NAME, constantTrue());

    assertEmptyConflictDetectionFilter();
  }

  private void assertEmptyConflictDetectionFilter() {
    Optional<ExprNodeGenericFuncDesc> filter = SessionStateUtil.getConflictDetectionFilter(conf, TABLE_NAME);
    assertFalse("Conflicts are detected against the entire table, without a filter", filter.isPresent());
  }

  private static ExprNodeGenericFuncDesc equalsFilter(int value) throws UDFArgumentException {
    ExprNodeDesc column = new ExprNodeColumnDesc(TypeInfoFactory.intTypeInfo, "a", "t", false);
    return ExprNodeGenericFuncDesc.newInstance(new GenericUDFOPEqual(),
        Arrays.asList(column, new ExprNodeConstantDesc(value)));
  }

  private static ExprNodeConstantDesc constantTrue() {
    return new ExprNodeConstantDesc(TypeInfoFactory.booleanTypeInfo, Boolean.TRUE);
  }
}
