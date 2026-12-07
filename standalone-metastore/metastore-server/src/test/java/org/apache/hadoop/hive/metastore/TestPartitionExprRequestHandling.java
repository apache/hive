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
package org.apache.hadoop.hive.metastore;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.PartFilterExprUtil.ExprKind;
import org.apache.hadoop.hive.metastore.annotation.MetastoreUnitTest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * Tests how the Metastore decides what to do with the partition expression of a request: only plain-text filters
 * are parsed, serialized expressions of legacy clients are refused unless the operator allows them.
 */
@Category(MetastoreUnitTest.class)
public class TestPartitionExprRequestHandling {

  private static final byte[] FILTER = "(ds = '2024-01-01')".getBytes(StandardCharsets.UTF_8);
  // not a plain-text filter, it stands for a serialized object, e.g. the one of the reported gadget chain
  private static final byte[] SERIALIZED = new byte[] {1, 2, 3, 4, 5, 6, 7, 8};
  private static final TableName TABLE = new TableName("hive", "db", "t");

  private static Configuration conf(boolean allowSerialized) {
    Configuration conf = MetastoreConf.newMetastoreConf();
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED, allowSerialized);
    return conf;
  }

  @Test
  public void testClassify() {
    Assert.assertEquals(ExprKind.NO_FILTER, PartFilterExprUtil.classify(null, null));
    Assert.assertEquals(ExprKind.NO_FILTER, PartFilterExprUtil.classify(new byte[0], true));
    Assert.assertEquals(ExprKind.NO_FILTER, PartFilterExprUtil.classify(new byte[] {-1}, null));
    Assert.assertEquals(ExprKind.STRING, PartFilterExprUtil.classify(FILTER, true));
    Assert.assertEquals(ExprKind.LEGACY, PartFilterExprUtil.classify(FILTER, null));
    Assert.assertEquals(ExprKind.LEGACY, PartFilterExprUtil.classify(FILTER, false));
    Assert.assertEquals(ExprKind.LEGACY, PartFilterExprUtil.classify(SERIALIZED, null));
  }

  @Test
  public void testStringFilterNeverAsksForTheLegacyProxy() throws Exception {
    AtomicBoolean asked = new AtomicBoolean();
    PartitionExpressionProxy proxy = PartFilterExprUtil.getProxy(conf(false), FILTER, true, () -> {
      asked.set(true);
      return null;
    });
    Assert.assertTrue(proxy instanceof StringPartitionExpressionProxy);
    Assert.assertFalse(asked.get());
  }

  @Test
  public void testSerializedExpressionRefusedWhenNotAllowed() {
    AtomicBoolean asked = new AtomicBoolean();
    try {
      PartFilterExprUtil.getProxy(conf(false), SERIALIZED, null, () -> {
        asked.set(true);
        return null;
      });
      Assert.fail("A serialized expression has to be refused");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
    // nothing that could decode the bytes was even created
    Assert.assertFalse(asked.get());
  }

  @Test
  public void testSerializedExpressionHandedToLegacyProxyWhenAllowed() throws Exception {
    PartitionExpressionProxy legacy = new DefaultPartitionExpressionProxy();
    Assert.assertSame(legacy, PartFilterExprUtil.getProxy(conf(true), SERIALIZED, null, () -> legacy));
  }

  @Test
  public void testPlainTextFilterIsParsed() throws Exception {
    ExpressionTree tree = PartFilterExprUtil.makeExpressionTree(new StringPartitionExpressionProxy(), FILTER, true,
        "__HIVE_DEFAULT_PARTITION__", MetastoreConf.newMetastoreConf());
    Assert.assertNotNull(tree);
  }

  @Test
  public void testUnparsablePlainTextFilterAsksTheClientToEvaluate() {
    byte[] bad = "ds = = 3 (".getBytes(StandardCharsets.UTF_8);
    try {
      PartFilterExprUtil.makeExpressionTree(new StringPartitionExpressionProxy(), bad, true,
          "__HIVE_DEFAULT_PARTITION__", MetastoreConf.newMetastoreConf());
      Assert.fail("The client has to evaluate a filter that cannot be pushed down");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
  }

  @Test
  public void testStringProxyDoesNotEvaluateInTheMetastore() {
    try {
      new StringPartitionExpressionProxy().filterPartitionsByExpr(null, FILTER, "__HIVE_DEFAULT_PARTITION__",
          new java.util.ArrayList<>());
      Assert.fail("The Metastore must not evaluate a filter in the JVM");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
  }

  @Test
  public void testAdmission() throws Exception {
    Assert.assertEquals(ExprKind.NO_FILTER, PartitionExprRequestPolicy.admit(conf(false), "api", TABLE, null, null));
    Assert.assertEquals(ExprKind.STRING, PartitionExprRequestPolicy.admit(conf(false), "api", TABLE, FILTER, true));
    Assert.assertEquals(ExprKind.LEGACY, PartitionExprRequestPolicy.admit(conf(true), "api", TABLE, SERIALIZED, null));
    try {
      PartitionExprRequestPolicy.admit(conf(false), "api", TABLE, SERIALIZED, null);
      Assert.fail("A legacy request has to be refused");
    } catch (MetaException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().startsWith(PartFilterExprUtil.CLIENT_EVAL_PREFIX));
    }
  }
}
