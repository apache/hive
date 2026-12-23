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

package org.apache.hadoop.hive.metastore;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.annotation.MetastoreUnitTest;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesRequest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.PartitionsByExprRequest;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.apache.hadoop.hive.metastore.metastore.FilterForPushDown;
import org.apache.hadoop.hive.metastore.client.builder.GetPartitionsArgs;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy;
import org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy.ExprKind;
import org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy.PreparedFilter;
import org.apache.hadoop.hive.metastore.metrics.Metrics;
import org.apache.hadoop.hive.metastore.metrics.MetricsConstants;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import com.codahale.metrics.Counter;

/**
 * Tests how the Metastore classifies and prepares partition filter expressions for store pushdown.
 */
@Category(MetastoreUnitTest.class)
public class TestPartitionExprRequestHandling {

  private static final byte[] FILTER = "(ds = '2024-01-01')".getBytes(StandardCharsets.UTF_8);
  private static final byte[] SERIALIZED = new byte[] {1, 2, 3, 4, 5, 6, 7, 8};
  private static final TableName TABLE = new TableName("hive", "db", "t");

  private Configuration configuration;

  @Before
  public void setUp() {
    configuration = conf(false);
    PartitionExprRequestPolicy.init(configuration);
  }

  private static Configuration conf(boolean allowSerialized) {
    Configuration conf = MetastoreConf.newMetastoreConf();
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED, allowSerialized);
    return conf;
  }

  /**
   * Legacy {@code IMetaStoreClient} callers (e.g. {@code BaseMetaStoreClient#listPartitionsByExpr})
   * send serialized expr bytes and leave {@code exprIsUtf8} unset on {@link PartitionsByExprRequest}.
   */
  @Test
  public void testOldClientThriftRequestUnsetExprIsUtf8() throws Exception {
    PartitionsByExprRequest req = new PartitionsByExprRequest("db", "t", ByteBuffer.wrap(SERIALIZED));
    Assert.assertFalse(req.isSetExprIsUtf8());
    Boolean exprIsUtf8 = req.isSetExprIsUtf8() ? req.isExprIsUtf8() : null;
    Assert.assertNull(exprIsUtf8);

   GetPartitionsArgs args = new GetPartitionsArgs.GetPartitionsArgsBuilder().expr(req.getExpr()).exprIsUtf8(exprIsUtf8)
        .defaultPartName(req.getDefaultPartitionName()).build();
    PreparedFilter legacyAllowed = PartitionExprRequestPolicy.prepareFilter(conf(true), args,
        "get_partitions_by_expr", TABLE);
    Assert.assertEquals(ExprKind.LEGACY, legacyAllowed.kind());

    try {
      PartitionExprRequestPolicy.prepareFilter(configuration, args,
          "get_partitions_by_expr", TABLE);
      Assert.fail("serialized expr must be refused when allow.serialized is false");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
  }

  /** Older MSCK sends UTF-8 filter bytes without exprIsUtf8. The Metastore applies them. */
  @Test
  public void testOldClientPlainTextBytesWithoutExprIsUtf8StaysOnServer() throws Exception {
    PartitionsByExprRequest req = new PartitionsByExprRequest("db", "t", ByteBuffer.wrap(FILTER));
    Assert.assertFalse(req.isSetExprIsUtf8());
    Boolean exprIsUtf8 = req.isSetExprIsUtf8() ? req.isExprIsUtf8() : null;
    Assert.assertEquals(ExprKind.TEXT, prepare(req.getExpr(), exprIsUtf8).kind());
  }

  @Test
  public void testPrepareFilterKinds() throws Exception {
    Assert.assertEquals(ExprKind.NO_FILTER, prepare(null, null).kind());
    Assert.assertEquals(ExprKind.NO_FILTER, prepare(new byte[0], true).kind());
    Assert.assertEquals(ExprKind.NO_FILTER, prepare(new byte[] {-1}, null).kind());
    Assert.assertEquals(ExprKind.STRING, prepare(FILTER, true).kind());
    Assert.assertEquals(ExprKind.TEXT, prepare(FILTER, null).kind());
    Assert.assertEquals(ExprKind.TEXT, prepare(FILTER, false).kind());
    Assert.assertEquals(ExprKind.LEGACY, prepare(conf(true), SERIALIZED, null).kind());
    try {
      prepare(SERIALIZED, null);
      Assert.fail("A legacy request has to be refused");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
  }

  @Test
  public void testPrepareIncrementsExprReqTotalOncePerFilter() throws Exception {
    long before = counter(MetricsConstants.EXPR_REQ_TOTAL_COUNT).getCount();
    prepare(FILTER, true);
    Assert.assertEquals(before + 1, counter(MetricsConstants.EXPR_REQ_TOTAL_COUNT).getCount());
    prepare(FILTER, true);
    Assert.assertEquals(before + 2, counter(MetricsConstants.EXPR_REQ_TOTAL_COUNT).getCount());
  }

  @Test
  public void testPrepareDoesNotCountEmptyFilter() throws Exception {
    long before = counter(MetricsConstants.EXPR_REQ_TOTAL_COUNT).getCount();
    prepare(new byte[0], null);
    prepare(new byte[] {-1}, true);
    Assert.assertEquals(before, counter(MetricsConstants.EXPR_REQ_TOTAL_COUNT).getCount());
  }

  @Test
  public void testSucceededSkipsNoFilter() {
    long before = counter(MetricsConstants.EXPR_REQ_SUC_COUNT).getCount();
    PartitionExprRequestPolicy.succeeded(ExprKind.NO_FILTER);
    Assert.assertEquals(before, counter(MetricsConstants.EXPR_REQ_SUC_COUNT).getCount());
    PartitionExprRequestPolicy.succeeded(ExprKind.STRING);
    Assert.assertEquals(before + 1, counter(MetricsConstants.EXPR_REQ_SUC_COUNT).getCount());
  }

  @Test
  public void testStringUsesDefaultProxy() throws Exception {
    PreparedFilter prepared = prepare(FILTER, true);
    Assert.assertTrue(prepared.expressionProxy() instanceof DefaultPartitionExpressionProxy);
  }

  @Test
  public void testLegacyAcceptedWhenConfigured() throws Exception {
    Configuration legacyConf = conf(true);
    PreparedFilter prepared = prepare(legacyConf, SERIALIZED, null);
    Assert.assertEquals(ExprKind.LEGACY, prepared.kind());
    Assert.assertNotNull(prepared.expressionProxy());
  }

  @Test
  public void testStringProxyDoesNotEvaluateInJvm() {
    try {
      new DefaultPartitionExpressionProxy().filterPartitionsByExpr(null, FILTER, "__HIVE_DEFAULT_PARTITION__",
          new ArrayList<>());
      Assert.fail("The Metastore must not evaluate a plain-text filter in the JVM");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
  }

  @Test
  public void testGetPartitionsArgsReqPreparedFilterWhenExprSet() {
    PartitionsByExprRequest req = new PartitionsByExprRequest("db", "t", ByteBuffer.wrap(FILTER));
    GetPartitionsArgs args = GetPartitionsArgs.from(req);
    try {
      args.getPreparedFilter();
      Assert.fail("expr without preparedFilter must fail");
    } catch (IllegalArgumentException expected) {
      // expected
    }
  }

  @Test
  public void testGetPartitionsArgsNoExprReturnsNonePreparedFilter() {
    PartitionsByExprRequest req = new PartitionsByExprRequest("db", "t", null);
    GetPartitionsArgs args = GetPartitionsArgs.from(req);
    Assert.assertTrue(args.getPreparedFilter().isEmpty());
  }

  @Test
  public void testGetPartitionsArgsBuilderCopiesPreparedFilter() throws Exception {
    PreparedFilter prepared = prepare(FILTER, true);
    GetPartitionsArgs base = new GetPartitionsArgs.GetPartitionsArgsBuilder()
        .expr(FILTER).preparedFilter(prepared).max(10).build();
    GetPartitionsArgs limited = new GetPartitionsArgs.GetPartitionsArgsBuilder(base).max(5).build();
    Assert.assertSame(prepared, limited.getPreparedFilter());
    Assert.assertEquals(5, limited.getMax());
  }

  @Test
  public void testUnparsableUtf8FilterAsksClientToEvaluate() throws Exception {
    byte[] bad = "ds = = 3 (".getBytes(StandardCharsets.UTF_8);
    try {
      prepare(bad, true);
      Assert.fail("The client has to evaluate a filter that cannot be parsed");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
  }

  @Test
  public void testPreparedFilterForStringFilter() throws Exception {
    PreparedFilter prepared = prepare(FILTER, true);
    ExpressionTree tree = prepared.tree();
    Assert.assertNotNull(tree);
    Assert.assertNotSame(ExpressionTree.EMPTY_TREE, tree);
  }

  @Test
  public void testLegacyNullTree() throws Exception {
    PreparedFilter legacyNull = new PreparedFilter(ExprKind.LEGACY, null, new DefaultPartitionExpressionProxy());
    Assert.assertFalse(legacyNull.isEmpty());
    PreparedFilter legacyEmpty = new PreparedFilter(ExprKind.LEGACY, ExpressionTree.EMPTY_TREE,
        new DefaultPartitionExpressionProxy());
    Assert.assertFalse(legacyEmpty.isEmpty());
    PreparedFilter none = PreparedFilter.none();
    Assert.assertTrue(none.isEmpty());
  }

  @Test
  public void testDenyLegacyReferencesConfig() {
    MetaException ex = PartitionExprRequestPolicy.denyLegacy();
    Assert.assertTrue(ex.getMessage(),
        ex.getMessage().contains(MetastoreConf.ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED.getVarname()));
  }

  @Test
  public void testFilterStringKinds() throws Exception {
    Assert.assertTrue(PreparedFilter.fromFilterString(null).isEmpty());
    Assert.assertTrue(PreparedFilter.fromFilterString("").isEmpty());
    PreparedFilter prepared = PreparedFilter.fromFilterString("ds = '2024-01-01'");
    Assert.assertEquals(ExprKind.FILTER, prepared.kind());
    Assert.assertNotNull(prepared.tree());
    Assert.assertFalse(prepared.isLegacy());
  }

  @Test
  public void testFilterCanBePushDownIsEval() throws Exception {
    PreparedFilter prepared = PreparedFilter.fromFilterString("ds = '2024-01-01'");
    List<FilterForPushDown> filters = prepared.eval(table(), emptyArgs(), configuration, false, true);
    Assert.assertEquals(1, filters.size());
    Assert.assertTrue(FilterForPushDown.getJdoFilter(filters).canPushDown());
    // No filter at all is always pushable.
    List<FilterForPushDown> none = PreparedFilter.none().eval(table(), emptyArgs(), configuration, false, true);
    Assert.assertTrue(FilterForPushDown.getJdoFilter(none).canPushDown());
  }

  /** A filter-string request has no client fallback: the Metastore explains why it was rejected. */
  @Test
  public void testFilterCannotPushDown() throws Exception {
    PreparedFilter prepared = PreparedFilter.fromFilterString("nope = 'x'");
    try {
      prepared.eval(table(), emptyArgs(), configuration, false, true);
      Assert.fail("A filter on a column that is not a partition key must be rejected");
    } catch (MetaException e) {
      Assert.assertFalse(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("is not a partitioning key"));
    }
  }

  /**
   * An older client sends {@code (year='2024')} for an integer key. SQL rejects the quoted literal and integral
   * JDO pushdown is off, but the Metastore must still apply the filter instead of asking the client to prune.
   */
  @Test
  public void testUnmarkedIntegralEqualityStaysOnServer() throws Exception {
    byte[] filter = "(year = '2024')".getBytes(StandardCharsets.UTF_8);
    PreparedFilter prepared = prepare(filter, null);
    Assert.assertEquals(ExprKind.TEXT, prepared.kind());
    Table intTable = table();
    intTable.setPartitionKeys(new ArrayList<>(List.of(new FieldSchema("year", "int", null))));
    List<FilterForPushDown> filters = prepared.eval(intTable, emptyArgs(), configuration, false, true);
    Assert.assertFalse(FilterForPushDown.getJdoFilter(filters).canPushDown());
    List<String> names = new ArrayList<>(List.of("year=2023", "year=2024", "year=__HIVE_DEFAULT_PARTITION__"));
    PartitionNameFilter.retain(intTable.getPartitionKeys(), prepared.tree(), "__HIVE_DEFAULT_PARTITION__", names);
    Assert.assertEquals(List.of("year=2024"), names);
  }

  @Test
  public void testUnmarkedIntegralComparisonPrunesWithoutClientEval() throws Exception {
    PreparedFilter prepared = prepare("(year > '2020')".getBytes(StandardCharsets.UTF_8), null);
    Assert.assertEquals(ExprKind.TEXT, prepared.kind());
    Table intTable = table();
    intTable.setPartitionKeys(new ArrayList<>(List.of(new FieldSchema("year", "int", null))));
    prepared.eval(intTable, emptyArgs(), configuration, false, true);
    List<String> names = new ArrayList<>(List.of("year=2019", "year=2021"));
    PartitionNameFilter.retain(intTable.getPartitionKeys(), prepared.tree(), "__HIVE_DEFAULT_PARTITION__", names);
    Assert.assertEquals(List.of("year=2021"), names);
  }

  @Test
  public void createThriftPartitionsReqKeepsExplicitParameterPatterns() {
    Configuration conf = conf(false);
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.METASTORE_PARTITIONS_PARAMETERS_EXCLUDE_PATTERN, "is_archived");
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.METASTORE_PARTITIONS_PARAMETERS_INCLUDE_PATTERN, "keep%");
    GetPartitionsByNamesRequest explicit = new GetPartitionsByNamesRequest("db", "t");
    explicit.setNames(new ArrayList<>());
    explicit.setExcludeParamKeyPattern("");
    explicit.setIncludeParamKeyPattern("");
    GetPartitionsByNamesRequest kept = MetaStoreUtils.createThriftPartitionsReq(
        GetPartitionsByNamesRequest.class, conf, explicit);
    Assert.assertEquals("", kept.getExcludeParamKeyPattern());
    Assert.assertEquals("", kept.getIncludeParamKeyPattern());

    GetPartitionsByNamesRequest plain = new GetPartitionsByNamesRequest("db", "t");
    plain.setNames(new ArrayList<>());
    GetPartitionsByNamesRequest filled = MetaStoreUtils.createThriftPartitionsReq(
        GetPartitionsByNamesRequest.class, conf, plain);
    Assert.assertEquals("is_archived", filled.getExcludeParamKeyPattern());
    Assert.assertEquals("keep%", filled.getIncludeParamKeyPattern());
  }

  /** An expression request still lets the client prune what the Metastore cannot push down. */
  @Test
  public void testExpressionReqClientToEval() throws Exception {
    PreparedFilter prepared = prepare("nope = 'x'".getBytes(StandardCharsets.UTF_8), true);
    Assert.assertEquals(ExprKind.STRING, prepared.kind());
    try {
      prepared.eval(table(), emptyArgs(), configuration, false, true);
      Assert.fail("The client has to evaluate a filter that cannot be pushed down");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
  }

  private static Table table() {
    Table table = new Table();
    table.setCatName("hive");
    table.setDbName("db");
    table.setTableName("t");
    table.setPartitionKeys(new ArrayList<>(List.of(new FieldSchema("ds", "string", null))));
    return table;
  }

  private static GetPartitionsArgs emptyArgs() {
    return new GetPartitionsArgs.GetPartitionsArgsBuilder().build();
  }

  private PreparedFilter prepare(byte[] expr, Boolean exprIsUtf8) throws MetaException {
    return prepare(configuration, expr, exprIsUtf8);
  }

  private static PreparedFilter prepare(Configuration conf, byte[] expr, Boolean exprIsUtf8) throws MetaException {
    return PartitionExprRequestPolicy.prepareFilter(conf,
        new GetPartitionsArgs.GetPartitionsArgsBuilder().expr(expr).exprIsUtf8(exprIsUtf8).build(), "api", TABLE);
  }

  private static Counter counter(String name) {
    return Metrics.getOrCreateCounter(name);
  }
}
