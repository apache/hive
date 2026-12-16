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

package org.apache.hive.service.cli.thrift;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.List;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.conf.HiveConfForTest;
import org.apache.hive.service.rpc.thrift.TCLIServiceConstants;
import org.apache.hive.service.rpc.thrift.TCloseSessionReq;
import org.apache.hive.service.rpc.thrift.TColumnDesc;
import org.apache.hive.service.rpc.thrift.TExecuteStatementReq;
import org.apache.hive.service.rpc.thrift.TExecuteStatementResp;
import org.apache.hive.service.rpc.thrift.TFetchOrientation;
import org.apache.hive.service.rpc.thrift.TFetchResultsReq;
import org.apache.hive.service.rpc.thrift.TFetchResultsResp;
import org.apache.hive.service.rpc.thrift.TGetResultSetMetadataReq;
import org.apache.hive.service.rpc.thrift.TGetResultSetMetadataResp;
import org.apache.hive.service.rpc.thrift.TOpenSessionReq;
import org.apache.hive.service.rpc.thrift.TOpenSessionResp;
import org.apache.hive.service.rpc.thrift.TPrimitiveTypeEntry;
import org.apache.hive.service.rpc.thrift.TProtocolVersion;
import org.apache.hive.service.rpc.thrift.TSessionHandle;
import org.apache.hive.service.rpc.thrift.TStatusCode;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Clients that predate GEOMETRY (protocol below V13) must see geometry columns as BINARY, while newer clients get
 * GEOMETRY with its CRS. The values are sent the same way to both.
 */
public class TestThriftCLIServiceGeometry {
  private static final String POINT_HEX = "0101000000000000000000F03F0000000000000040";
  private static final String QUERY = "select ST_GeomFromWKB(unhex('" + POINT_HEX + "'), 'EPSG:3857') as g, " +
      "ST_GeomFromWKB(unhex('" + POINT_HEX + "'), 'OGC:CRS84') as g_default, unhex('" + POINT_HEX + "') as b";

  private EmbeddedThriftBinaryCLIService service;

  @Before
  public void setUp() {
    service = new EmbeddedThriftBinaryCLIService();
    HiveConf hiveConf = new HiveConfForTest(getClass());
    hiveConf.setVar(ConfVars.HIVE_AUTHORIZATION_MANAGER,
        "org.apache.hadoop.hive.ql.security.authorization.plugin.sqlstd.SQLStdHiveAuthorizerFactory");
    hiveConf.setBoolVar(ConfVars.HIVE_SERVER2_ENABLE_DOAS, false);
    hiveConf.setVar(ConfVars.HIVE_LOCK_MANAGER, "org.apache.hadoop.hive.ql.lockmgr.EmbeddedLockManager");
    service.init(hiveConf);
  }

  @After
  public void tearDown() {
    service.stop();
  }

  @Test
  public void testClientBeforeV13SeesBinary() throws Exception {
    List<TColumnDesc> columns = runQuery(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V12);

    for (int i = 0; i < 3; i++) {
      TPrimitiveTypeEntry entry = columns.get(i).getTypeDesc().getTypes().get(0).getPrimitiveEntry();
      assertEquals(TTypeId.BINARY_TYPE, entry.getType());
      assertFalse(entry.isSetTypeQualifiers());
    }
  }

  @Test
  public void testV13ClientSeesGeometryWithCrs() throws Exception {
    List<TColumnDesc> columns = runQuery(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V13);

    assertGeometry(columns.get(0), "EPSG:3857");
    assertGeometry(columns.get(1), "OGC:CRS84");
    assertEquals(TTypeId.BINARY_TYPE, columns.get(2).getTypeDesc().getTypes().get(0).getPrimitiveEntry().getType());
  }

  private static void assertGeometry(TColumnDesc column, String crs) {
    TPrimitiveTypeEntry entry = column.getTypeDesc().getTypes().get(0).getPrimitiveEntry();
    assertEquals(TTypeId.GEOMETRY_TYPE, entry.getType());
    assertEquals(crs, entry.getTypeQualifiers().getQualifiers().get(TCLIServiceConstants.CRS).getStringValue());
  }

  /**
   * Runs the query in a session of the given protocol, checks the fetched values and returns the result schema.
   */
  private List<TColumnDesc> runQuery(TProtocolVersion protocol) throws Exception {
    TOpenSessionReq openReq = new TOpenSessionReq();
    openReq.setClient_protocol(protocol);
    openReq.setUsername("anonymous");
    openReq.setPassword("anonymous");
    TOpenSessionResp openResp = service.OpenSession(openReq);
    assertEquals(TStatusCode.SUCCESS_STATUS, openResp.getStatus().getStatusCode());
    assertEquals(protocol, openResp.getServerProtocolVersion());
    TSessionHandle session = openResp.getSessionHandle();
    try {
      TExecuteStatementResp execResp = service.ExecuteStatement(new TExecuteStatementReq(session, QUERY));
      assertEquals(execResp.getStatus().toString(), TStatusCode.SUCCESS_STATUS, execResp.getStatus().getStatusCode());

      TGetResultSetMetadataResp metadataResp =
          service.GetResultSetMetadata(new TGetResultSetMetadataReq(execResp.getOperationHandle()));
      assertEquals(TStatusCode.SUCCESS_STATUS, metadataResp.getStatus().getStatusCode());

      TFetchResultsResp fetchResp = service.FetchResults(
          new TFetchResultsReq(execResp.getOperationHandle(), TFetchOrientation.FETCH_NEXT, 10));
      assertEquals(TStatusCode.SUCCESS_STATUS, fetchResp.getStatus().getStatusCode());
      byte[] point = HexFormat.of().parseHex(POINT_HEX);
      for (int i = 0; i < 3; i++) {
        List<ByteBuffer> values = fetchResp.getResults().getColumns().get(i).getBinaryVal().getValues();
        assertEquals(1, values.size());
        ByteBuffer value = values.get(0);
        byte[] bytes = new byte[value.remaining()];
        value.duplicate().get(bytes);
        assertArrayEquals(point, bytes);
      }
      return metadataResp.getSchema().getColumns();
    } finally {
      service.CloseSession(new TCloseSessionReq(session));
    }
  }
}
