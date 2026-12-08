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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionsByExprRequest;
import org.apache.hadoop.hive.ql.exec.SerializationUtilities;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeColumnDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeConstantDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDFOPEqual;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class TestStringPartitionFilterMetaStoreClient {

  @Mock
  private IMetaStoreClient delegate;

  private StringPartitionFilterMetaStoreClient client;

  @Before
  public void setUp() {
    client = StringPartitionFilterMetaStoreClient.newClient(new HiveConf(), delegate);
  }

  @Test
  public void listPartitionsByExprConvertsSerializedPredicateToUtf8() throws Exception {
    List<ExprNodeDesc> children = new ArrayList<>();
    children.add(new ExprNodeColumnDesc(TypeInfoFactory.stringTypeInfo, "ds", "tab", true));
    children.add(new ExprNodeConstantDesc(TypeInfoFactory.stringTypeInfo, "2026-08-11"));
    ExprNodeGenericFuncDesc expr =
        new ExprNodeGenericFuncDesc(TypeInfoFactory.booleanTypeInfo, new GenericUDFOPEqual(), children);
    byte[] serialized = SerializationUtilities.serializeObjectWithTypeInformation(expr);

    PartitionsByExprRequest in =
        new PartitionsByExprRequest("db", "tbl", ByteBuffer.wrap(serialized));
    in.setCatName("hive");
    assertFalse(in.isSetExprIsUtf8());

    when(delegate.listPartitionsByExpr(any(), any())).thenAnswer(inv -> {
      PartitionsByExprRequest sent = inv.getArgument(0);
      assertTrue(sent.isSetExprIsUtf8());
      assertTrue(sent.isExprIsUtf8());
      String filter = new String(sent.getExpr(), StandardCharsets.UTF_8);
      assertTrue(filter.contains("ds"));
      List<Partition> out = inv.getArgument(1);
      out.add(new Partition());
      return false;
    });

    List<Partition> result = new ArrayList<>();
    assertEquals(false, client.listPartitionsByExpr(in, result));
    assertEquals(1, result.size());
  }

  @Test
  public void legacyListPartitionsByExprOverloadConvertsToUtf8() throws Exception {
    List<ExprNodeDesc> children = new ArrayList<>();
    children.add(new ExprNodeColumnDesc(TypeInfoFactory.stringTypeInfo, "p1", "tab", true));
    children.add(new ExprNodeConstantDesc(TypeInfoFactory.stringTypeInfo, "b"));
    ExprNodeGenericFuncDesc expr =
        new ExprNodeGenericFuncDesc(TypeInfoFactory.booleanTypeInfo, new GenericUDFOPEqual(), children);
    byte[] serialized = SerializationUtilities.serializeObjectWithTypeInformation(expr);

    when(delegate.listPartitionsByExpr(any(), any())).thenAnswer(inv -> {
      PartitionsByExprRequest sent = inv.getArgument(0);
      assertTrue(sent.isExprIsUtf8());
      return false;
    });

    List<Partition> result = new ArrayList<>();
    client.listPartitionsByExpr("hive", "db", "tbl", serialized, "__HIVE_DEFAULT_PARTITION__", -1, result);
  }

  @Test
  public void utf8RequestPassesThroughWithoutReserializing() throws Exception {
    byte[] utf8Filter = "(ds = '2026-08-11')".getBytes(StandardCharsets.UTF_8);
    PartitionsByExprRequest in = new PartitionsByExprRequest("db", "tbl", ByteBuffer.wrap(utf8Filter));
    in.setExprIsUtf8(true);
    in.setCatName("hive");

    when(delegate.listPartitionsByExpr(any(), any())).thenAnswer(inv -> {
      PartitionsByExprRequest sent = inv.getArgument(0);
      assertTrue(sent.isSetExprIsUtf8());
      assertTrue(sent.isExprIsUtf8());
      assertSame(in.getExpr(), sent.getExpr());
      return false;
    });

    client.listPartitionsByExpr(in, new ArrayList<>());
  }
}
