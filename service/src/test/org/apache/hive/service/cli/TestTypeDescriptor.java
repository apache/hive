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

package org.apache.hive.service.cli;

import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.serde2.thrift.Type;
import org.apache.hive.service.rpc.thrift.TCLIServiceConstants;
import org.apache.hive.service.rpc.thrift.TPrimitiveTypeEntry;
import org.apache.hive.service.rpc.thrift.TProtocolVersion;
import org.apache.hive.service.rpc.thrift.TTableSchema;
import org.apache.hive.service.rpc.thrift.TTypeDesc;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

public class TestTypeDescriptor {

  private static TPrimitiveTypeEntry primitiveEntry(TTypeDesc desc) {
    return desc.getTypes().get(0).getPrimitiveEntry();
  }

  private static String crs(TPrimitiveTypeEntry entry) {
    return entry.getTypeQualifiers().getQualifiers().get(TCLIServiceConstants.CRS).getStringValue();
  }

  @Test
  public void testGeometryCrsIsSentAsTypeQualifier() {
    TPrimitiveTypeEntry entry = primitiveEntry(new TypeDescriptor("geometry('EPSG:3857')").toTTypeDesc());

    assertEquals(TTypeId.GEOMETRY_TYPE, entry.getType());
    assertEquals("EPSG:3857", crs(entry));
  }

  @Test
  public void testDefaultGeometryCrsIsSentExplicitly() {
    assertEquals("OGC:CRS84", crs(primitiveEntry(new TypeDescriptor("geometry").toTTypeDesc())));
    assertEquals("OGC:CRS84", crs(primitiveEntry(new TypeDescriptor("geometry('ogc:crs84')").toTTypeDesc())));
  }

  @Test
  public void testGeometryCrsRoundTrip() {
    TypeDescriptor received = new TypeDescriptor(new TypeDescriptor("geometry('EPSG:4326')").toTTypeDesc());

    assertEquals(Type.GEOMETRY_TYPE, received.getType());
    assertEquals("EPSG:4326", received.getTypeQualifiers().getCrs());
  }

  @Test
  public void testGeometryIsBinaryBeforeV13() {
    TPrimitiveTypeEntry entry = primitiveEntry(new TypeDescriptor("geometry('EPSG:3857')")
        .toTTypeDesc(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V12));

    assertEquals(TTypeId.BINARY_TYPE, entry.getType());
    assertFalse(entry.isSetTypeQualifiers());

    assertEquals(TTypeId.BINARY_TYPE, primitiveEntry(new TypeDescriptor("geometry")
        .toTTypeDesc(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V1)).getType());
  }

  @Test
  public void testGeometryFromV13() {
    TPrimitiveTypeEntry entry = primitiveEntry(new TypeDescriptor("geometry('EPSG:3857')")
        .toTTypeDesc(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V13));

    assertEquals(TTypeId.GEOMETRY_TYPE, entry.getType());
    assertEquals("EPSG:3857", crs(entry));
  }

  @Test
  public void testOtherTypesDoNotDependOnProtocol() {
    for (TProtocolVersion version : TProtocolVersion.values()) {
      TPrimitiveTypeEntry decimal = primitiveEntry(new TypeDescriptor("decimal(10,2)").toTTypeDesc(version));
      assertEquals(TTypeId.DECIMAL_TYPE, decimal.getType());
      assertEquals(10, decimal.getTypeQualifiers().getQualifiers().get(TCLIServiceConstants.PRECISION).getI32Value());
      assertEquals(TTypeId.BINARY_TYPE, primitiveEntry(new TypeDescriptor("binary").toTTypeDesc(version)).getType());
      assertNull(primitiveEntry(new TypeDescriptor("binary").toTTypeDesc(version)).getTypeQualifiers());
    }
  }

  @Test
  public void testTableSchemaForProtocol() {
    List<FieldSchema> fields = Arrays.asList(
        new FieldSchema("id", "int", null),
        new FieldSchema("g", "geometry('EPSG:3857')", "location"),
        new FieldSchema("b", "binary", null));
    TableSchema schema = new TableSchema(fields);

    TTableSchema old = schema.toTTableSchema(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V12);
    assertEquals(TTypeId.INT_TYPE, primitiveEntry(old.getColumns().get(0).getTypeDesc()).getType());
    assertEquals(TTypeId.BINARY_TYPE, primitiveEntry(old.getColumns().get(1).getTypeDesc()).getType());
    assertEquals("g", old.getColumns().get(1).getColumnName());
    assertEquals("location", old.getColumns().get(1).getComment());
    assertEquals(2, old.getColumns().get(1).getPosition());

    TTableSchema current = schema.toTTableSchema(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V13);
    TPrimitiveTypeEntry geometry = primitiveEntry(current.getColumns().get(1).getTypeDesc());
    assertEquals(TTypeId.GEOMETRY_TYPE, geometry.getType());
    assertEquals("EPSG:3857", crs(geometry));
    assertEquals(TTypeId.BINARY_TYPE, primitiveEntry(current.getColumns().get(2).getTypeDesc()).getType());
  }
}
