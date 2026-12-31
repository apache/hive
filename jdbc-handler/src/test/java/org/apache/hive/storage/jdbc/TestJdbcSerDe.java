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
package org.apache.hive.storage.jdbc;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.Constants;
import org.apache.hadoop.hive.serde2.objectinspector.StructField;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.JavaBinaryObjectInspector;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.MapWritable;
import org.apache.hadoop.io.ObjectWritable;
import org.apache.hadoop.io.Text;
import org.junit.Test;

/**
 * Tests the BINARY representation returned by {@link JdbcSerDe}.
 */
public class TestJdbcSerDe {
  @Test
  public void testBinaryDeserializesAsByteArray() throws Exception {
    JdbcSerDe serDe = createBinarySerDe();
    StructObjectInspector inspector = (StructObjectInspector) serDe.getObjectInspector();
    StructField field = inspector.getStructFieldRef("data");
    assertTrue(field.getFieldObjectInspector() instanceof JavaBinaryObjectInspector);

    byte[] expected = new byte[] {1, 2, 3};
    MapWritable input = new MapWritable();
    input.put(new Text("data"), new ObjectWritable(expected));

    Object value = ((List<?>) serDe.deserialize(input)).get(0);
    assertTrue(value instanceof byte[]);
    assertArrayEquals(expected, (byte[]) value);
    assertArrayEquals(expected,
        ((JavaBinaryObjectInspector) field.getFieldObjectInspector()).getPrimitiveJavaObject(value));
  }

  @Test
  public void testBytesWritableIsAlsoNormalizedToByteArray() throws Exception {
    JdbcSerDe serDe = createBinarySerDe();
    byte[] expected = new byte[] {4, 5, 6};
    MapWritable input = new MapWritable();
    input.put(new Text("data"), new ObjectWritable(new BytesWritable(expected)));

    Object value = ((List<?>) serDe.deserialize(input)).get(0);
    assertTrue(value instanceof byte[]);
    assertArrayEquals(expected, (byte[]) value);
  }

  private static JdbcSerDe createBinarySerDe() throws Exception {
    Properties properties = new Properties();
    properties.setProperty(Constants.JDBC_DATABASE_TYPE, "H2");
    properties.setProperty(Constants.JDBC_URL, "jdbc:h2:mem:jdbc_serde;MODE=MySQL;DB_CLOSE_DELAY=-1");
    properties.setProperty(Constants.JDBC_DRIVER, "org.h2.Driver");
    properties.setProperty(Constants.JDBC_TABLE, "t");
    properties.setProperty(Constants.JDBC_QUERY, "select data from t");
    properties.setProperty(Constants.JDBC_QUERY_FIELD_NAMES, "data");
    properties.setProperty(Constants.JDBC_QUERY_FIELD_TYPES, "binary");

    JdbcSerDe serDe = new JdbcSerDe();
    serDe.initialize(new Configuration(), properties, new Properties());
    return serDe;
  }
}
