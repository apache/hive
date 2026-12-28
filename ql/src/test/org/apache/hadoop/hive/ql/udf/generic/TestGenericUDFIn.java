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
package org.apache.hadoop.hive.ql.udf.generic;

import org.apache.hadoop.hive.ql.udf.generic.GenericUDF.DeferredJavaObject;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF.DeferredObject;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.io.BooleanWritable;
import org.apache.hadoop.io.BytesWritable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestGenericUDFIn {

  private static final byte[] POINT_1_2 = {
      0x01, 0x01, 0x00, 0x00, 0x00, 0, 0, 0, 0, 0, 0, (byte) 0xf0, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0x40};
  private static final byte[] POINT_3_4 = {
      0x01, 0x01, 0x00, 0x00, 0x00, 0, 0, 0, 0, 0, 0, 0x08, 0x40, 0, 0, 0, 0, 0, 0, 0x10, 0x40};

  @ParameterizedTest
  @ValueSource(strings = {"binary", "geometry", "geometry('EPSG:3857')"})
  void testBytesInConstantList(String typeName) throws Exception {
    PrimitiveTypeInfo typeInfo = (PrimitiveTypeInfo) TypeInfoFactory.getPrimitiveTypeInfo(typeName);
    ObjectInspector valueOI = PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(typeInfo);
    ObjectInspector[] arguments = {
        valueOI,
        PrimitiveObjectInspectorFactory.getPrimitiveWritableConstantObjectInspector(
            typeInfo, new BytesWritable(POINT_1_2.clone()))};

    try (GenericUDFIn udf = new GenericUDFIn()) {
      udf.initialize(arguments);
      assertTrue(evaluate(udf, POINT_1_2.clone()));
      assertFalse(evaluate(udf, POINT_3_4.clone()));
    }
  }

  private static boolean evaluate(GenericUDFIn udf, byte[] value) throws Exception {
    DeferredObject[] arguments = {
        new DeferredJavaObject(new BytesWritable(value)), new DeferredJavaObject(new BytesWritable(POINT_1_2.clone()))};
    return ((BooleanWritable) udf.evaluate(arguments)).get();
  }
}
