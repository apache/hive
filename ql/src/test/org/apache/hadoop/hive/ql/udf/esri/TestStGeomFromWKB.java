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
package org.apache.hadoop.hive.ql.udf.esri;

import java.util.HexFormat;

import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF.DeferredJavaObject;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF.DeferredObject;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.junit.Test;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TestStGeomFromWKB {

  // POINT (1 2), little endian
  private static final byte[] WKB_POINT = new byte[] {
      0x01, 0x01, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, (byte) 0xf0, 0x3f,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40 };

  private static ObjectInspector crs(String crs) {
    return PrimitiveObjectInspectorFactory.getPrimitiveWritableConstantObjectInspector(
        TypeInfoFactory.stringTypeInfo, new Text(crs));
  }

  private static Object evaluate(ST_GeomFromWKB udf, Object... values) throws HiveException {
    DeferredObject[] arguments = new DeferredObject[values.length];
    for (int i = 0; i < values.length; i++) {
      arguments[i] = new DeferredJavaObject(values[i]);
    }
    return udf.evaluate(arguments);
  }

  @Test
  public void testGeometryWithCrs() throws Exception {
    ST_GeomFromWKB udf = new ST_GeomFromWKB();
    PrimitiveObjectInspector output = (PrimitiveObjectInspector) udf.initialize(new ObjectInspector[] {
        PrimitiveObjectInspectorFactory.writableBinaryObjectInspector, crs("EPSG:3857") });
    assertEquals(TypeInfoFactory.getGeometryTypeInfo("EPSG:3857"), output.getTypeInfo());
    assertEquals(new BytesWritable(WKB_POINT), evaluate(udf, new BytesWritable(WKB_POINT), null));
    assertNull(evaluate(udf, null, null));
    assertEquals("ST_GeomFromWKB(wkb, 'EPSG:3857')", udf.getDisplayString(new String[] {"wkb", "'EPSG:3857'"}));
  }

  @Test
  public void testDefaultCrsIsNormalized() throws Exception {
    PrimitiveObjectInspector output = (PrimitiveObjectInspector) new ST_GeomFromWKB().initialize(
        new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableBinaryObjectInspector, crs("ogc:crs84") });
    assertEquals(TypeInfoFactory.geometryTypeInfo, output.getTypeInfo());
  }

  @Test
  public void testNullValueWithCrs() throws Exception {
    ST_GeomFromWKB udf = new ST_GeomFromWKB();
    PrimitiveObjectInspector output = (PrimitiveObjectInspector) udf.initialize(new ObjectInspector[] {
        PrimitiveObjectInspectorFactory.writableVoidObjectInspector, crs("EPSG:4326") });
    assertEquals(TypeInfoFactory.getGeometryTypeInfo("EPSG:4326"), output.getTypeInfo());
    assertNull(evaluate(udf, (Object) null, null));
  }

  @Test
  public void testInvalidWkbIsRejected() throws Exception {
    ST_GeomFromWKB udf = new ST_GeomFromWKB();
    udf.initialize(new ObjectInspector[] {
        PrimitiveObjectInspectorFactory.writableBinaryObjectInspector, crs("EPSG:3857") });
    byte[] ewkb = new byte[] {0x01, 0x01, 0x00, 0x00, 0x20, (byte) 0xe6, 0x10, 0x00, 0x00};
    for (byte[] invalid : new byte[][] {new byte[] {0x01, 0x01}, ewkb, "POINT (1 2)".getBytes(UTF_8)}) {
      HiveException e = assertThrows(HiveException.class, () -> evaluate(udf, new BytesWritable(invalid), null));
      assertTrue(e.getMessage(),
          e.getMessage().startsWith("ST_GeomFromWKB cannot create geometry('EPSG:3857'): Invalid WKB: "));
    }
  }

  @Test
  public void testCrsMustBeConstantString() {
    ObjectInspector binary = PrimitiveObjectInspectorFactory.writableBinaryObjectInspector;
    assertThrows(UDFArgumentException.class, () -> new ST_GeomFromWKB().initialize(
        new ObjectInspector[] { binary, PrimitiveObjectInspectorFactory.writableStringObjectInspector }));
    assertThrows(UDFArgumentException.class, () -> new ST_GeomFromWKB().initialize(
        new ObjectInspector[] { binary, crs("a'b") }));
    assertThrows(UDFArgumentException.class, () -> new ST_GeomFromWKB().initialize(
        new ObjectInspector[] { binary, PrimitiveObjectInspectorFactory.writableDoubleObjectInspector }));
    assertThrows(UDFArgumentException.class, () -> new ST_GeomFromWKB().initialize(
        new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableStringObjectInspector, crs("EPSG:3857") }));
  }

  @Test
  public void testLegacyFormsReturnEsriBinary() throws Exception {
    ST_GeomFromWKB udf = new ST_GeomFromWKB();
    ObjectInspector output = udf.initialize(
        new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableBinaryObjectInspector });
    assertEquals(TypeInfoFactory.binaryTypeInfo, ((PrimitiveObjectInspector) output).getTypeInfo());
    BytesWritable esri = (BytesWritable) evaluate(udf, new BytesWritable(WKB_POINT));
    assertEquals(GeometryUtils.OGCType.ST_POINT, GeometryUtils.getType(esri));
    assertEquals(GeometryUtils.WKID_UNKNOWN, GeometryUtils.getWKID(esri));

    udf = new ST_GeomFromWKB();
    udf.initialize(new ObjectInspector[] {
        PrimitiveObjectInspectorFactory.writableBinaryObjectInspector,
        PrimitiveObjectInspectorFactory.writableIntObjectInspector });
    esri = (BytesWritable) evaluate(udf, new BytesWritable(WKB_POINT), new IntWritable(4326));
    assertEquals(4326, GeometryUtils.getWKID(esri));
    assertNull(evaluate(udf, new BytesWritable(WKB_POINT), null));
  }

  @Test
  public void testAsBinaryAcceptsGeometry() throws Exception {
    ST_AsBinary asBinary = new ST_AsBinary();
    PrimitiveObjectInspector output = (PrimitiveObjectInspector) asBinary.initialize(new ObjectInspector[] {
        PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(
            TypeInfoFactory.getGeometryTypeInfo("EPSG:3857")) });
    assertEquals(TypeInfoFactory.binaryTypeInfo, output.getTypeInfo());
    assertEquals(new BytesWritable(WKB_POINT),
        asBinary.evaluate(new DeferredObject[] { new DeferredJavaObject(new BytesWritable(WKB_POINT)) }));
    assertNull(asBinary.evaluate(new DeferredObject[] { new DeferredJavaObject(null) }));
  }

  @Test
  public void testAsBinaryOfLegacyGeometryRoundTrips() throws Exception {
    ST_GeomFromWKB fromWkb = new ST_GeomFromWKB();
    fromWkb.initialize(new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableBinaryObjectInspector });
    BytesWritable esri = (BytesWritable) evaluate(fromWkb, new BytesWritable(WKB_POINT));

    ST_AsBinary asBinary = new ST_AsBinary();
    asBinary.initialize(new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableBinaryObjectInspector });
    BytesWritable bigEndian = new BytesWritable(HexFormat.of().parseHex("00000000013FF00000000000004000000000000000"));
    assertEquals(bigEndian, asBinary.evaluate(new DeferredObject[] { new DeferredJavaObject(esri) }));
  }
}
