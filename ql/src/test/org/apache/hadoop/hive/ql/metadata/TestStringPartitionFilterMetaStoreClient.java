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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.PartitionDropOptions;
import org.apache.hadoop.hive.metastore.Warehouse;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesRequest;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesResult;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionsByExprRequest;
import org.apache.hadoop.hive.metastore.api.RequestPartsSpec;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.ql.exec.SerializationUtilities;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeColumnDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeConstantDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDFOPEqual;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDFOPNotEqual;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDFOPNull;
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
      assertArrayEquals(utf8Filter, sent.getExpr());
      return false;
    });

    client.listPartitionsByExpr(in, new ArrayList<>());
  }

  @Test
  public void conversionUsesRequestDefaultPartitionName() throws Exception {
    List<ExprNodeDesc> children = new ArrayList<>();
    children.add(new ExprNodeColumnDesc(TypeInfoFactory.stringTypeInfo, "ds", "tab", true));
    ExprNodeGenericFuncDesc expr =
        new ExprNodeGenericFuncDesc(TypeInfoFactory.booleanTypeInfo, new GenericUDFOPNull(), children);
    byte[] serialized = SerializationUtilities.serializeObjectWithTypeInformation(expr);
    PartitionsByExprRequest in = new PartitionsByExprRequest("db", "tbl", ByteBuffer.wrap(serialized));
    in.setDefaultPartitionName("custom_null");
    String configured = HiveConf.getVar(new HiveConf(), HiveConf.ConfVars.DEFAULT_PARTITION_NAME);

    when(delegate.listPartitionsByExpr(any(), any())).thenAnswer(inv -> {
      PartitionsByExprRequest sent = inv.getArgument(0);
      String filter = new String(sent.getExpr(), StandardCharsets.UTF_8);
      assertTrue(filter, filter.contains("custom_null"));
      assertFalse(filter, filter.contains(configured));
      return false;
    });

    client.listPartitionsByExpr(in, new ArrayList<>());
  }

  @Test
  public void dropByNameDoesNotReadExpressionUnion() throws Exception {
    RequestPartsSpec spec = new RequestPartsSpec();
    spec.setNames(Collections.singletonList("ds=2026-08-11"));
    when(delegate.dropPartitions(any(TableName.class), any(RequestPartsSpec.class), any(PartitionDropOptions.class),
        nullable(EnvironmentContext.class))).thenReturn(new ArrayList<>());

    client.dropPartitions(new TableName("hive", "db", "tbl"), spec, new PartitionDropOptions(), null);

    verify(delegate).dropPartitions(any(TableName.class), any(RequestPartsSpec.class), any(PartitionDropOptions.class),
        nullable(EnvironmentContext.class));
  }

  @Test
  public void fallbackLimitsNamesBeforeFetchAndKeepsProjection() throws Exception {
    List<String> cached = new ArrayList<>(Arrays.asList("ds=a", "ds=b", "ds=c"));
    List<GetPartitionsByNamesRequest> seen = stubFallback(cached);
    PartitionsByExprRequest in = serializedRequest(notEqual("ds", "zzz"));
    in.setMaxParts((short) 1);
    in.setSkipColumnSchemaForPartition(true);
    in.setIncludeParamKeyPattern("keep_.*");
    in.setExcludeParamKeyPattern("skip_.*");

    List<Partition> result = new ArrayList<>();
    client.listPartitionsByExpr(in, result);

    assertEquals(Arrays.asList("ds=a", "ds=b", "ds=c"), cached);
    assertEquals(1, seen.size());
    assertEquals(1, seen.get(0).getNames().size());
    assertTrue(seen.get(0).isSkipColumnSchemaForPartition());
    assertEquals("keep_.*", seen.get(0).getIncludeParamKeyPattern());
    assertEquals("skip_.*", seen.get(0).getExcludeParamKeyPattern());
    assertEquals(1, result.size());
    assertTrue(result.get(0).getSd().getCols() == null || result.get(0).getSd().getCols().isEmpty());
  }

  @Test
  public void fallbackWithZeroMaxFetchesNothing() throws Exception {
    List<String> cached = new ArrayList<>(Arrays.asList("ds=a", "ds=b", "ds=c"));
    stubFallback(cached);
    PartitionsByExprRequest in = serializedRequest(notEqual("ds", "zzz"));
    in.setMaxParts((short) 0);

    List<Partition> result = new ArrayList<>();
    client.listPartitionsByExpr(in, result);

    assertTrue(result.isEmpty());
    assertEquals(3, cached.size());
    verify(delegate, never()).getPartitionsByNames(any());
  }

  @Test
  public void fallbackKeepsDefaultPartitionWhenEqualToRequestMarker() throws Exception {
    List<String> cached = new ArrayList<>(Arrays.asList("ds=custom_null", "ds=a"));
    List<GetPartitionsByNamesRequest> seen = stubFallback(cached);
    PartitionsByExprRequest in = serializedRequest(equal("ds", "custom_null"));
    in.setDefaultPartitionName("custom_null");

    client.listPartitionsByExpr(in, new ArrayList<>());

    assertEquals(Collections.singletonList("ds=custom_null"), seen.get(0).getNames());
  }

  private List<GetPartitionsByNamesRequest> stubFallback(List<String> cachedNames) throws Exception {
    when(delegate.getTable(any(GetTableRequest.class))).thenReturn(partitionedTable());
    when(delegate.listPartitionNames(anyString(), anyString(), anyString(), eq(-1))).thenReturn(cachedNames);
    when(delegate.listPartitionsByExpr(any(), any())).thenThrow(
        new IMetaStoreClient.IncompatibleMetastoreException("PARTITION_EXPR_CLIENT_EVAL: test"));
    List<GetPartitionsByNamesRequest> seen = new ArrayList<>();
    when(delegate.getPartitionsByNames(any())).thenAnswer(inv -> {
      GetPartitionsByNamesRequest req = inv.getArgument(0);
      seen.add(req);
      List<Partition> parts = new ArrayList<>();
      for (String name : req.getNames()) {
        Partition partition = new Partition();
        partition.setValues(new ArrayList<>(Warehouse.makeSpecFromName(name).values()));
        StorageDescriptor sd = new StorageDescriptor();
        sd.setLocation("file:/tmp/tbl/" + name);
        partition.setSd(sd);
        parts.add(partition);
      }
      GetPartitionsByNamesResult response = new GetPartitionsByNamesResult();
      response.setPartitions(parts);
      return response;
    });
    return seen;
  }

  private static org.apache.hadoop.hive.metastore.api.Table partitionedTable() {
    org.apache.hadoop.hive.metastore.api.Table table = new org.apache.hadoop.hive.metastore.api.Table();
    table.setCatName("hive");
    table.setDbName("db");
    table.setTableName("tbl");
    table.setPartitionKeys(Collections.singletonList(new FieldSchema("ds", "string", "")));
    StorageDescriptor sd = new StorageDescriptor();
    sd.setCols(Collections.singletonList(new FieldSchema("c", "int", "")));
    sd.setLocation("file:/tmp/tbl");
    table.setSd(sd);
    return table;
  }

  private static PartitionsByExprRequest serializedRequest(ExprNodeGenericFuncDesc expr) throws Exception {
    byte[] serialized = SerializationUtilities.serializeObjectWithTypeInformation(expr);
    PartitionsByExprRequest request = new PartitionsByExprRequest("db", "tbl", ByteBuffer.wrap(serialized));
    request.setCatName("hive");
    return request;
  }

  private static ExprNodeGenericFuncDesc equal(String column, String value) {
    return comparison(new GenericUDFOPEqual(), column, value);
  }

  private static ExprNodeGenericFuncDesc notEqual(String column, String value) {
    return comparison(new GenericUDFOPNotEqual(), column, value);
  }

  private static ExprNodeGenericFuncDesc comparison(org.apache.hadoop.hive.ql.udf.generic.GenericUDF udf, String column,
      String value) {
    List<ExprNodeDesc> children = new ArrayList<>();
    children.add(new ExprNodeColumnDesc(TypeInfoFactory.stringTypeInfo, column, "tbl", true));
    children.add(new ExprNodeConstantDesc(TypeInfoFactory.stringTypeInfo, value));
    return new ExprNodeGenericFuncDesc(TypeInfoFactory.booleanTypeInfo, udf, children);
  }
}
