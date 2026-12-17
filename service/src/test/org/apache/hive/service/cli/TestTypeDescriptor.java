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

import org.apache.hadoop.hive.serde2.thrift.Type;
import org.apache.hive.service.rpc.thrift.TCLIServiceConstants;
import org.apache.hive.service.rpc.thrift.TPrimitiveTypeEntry;
import org.apache.hive.service.rpc.thrift.TTypeDesc;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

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
}
