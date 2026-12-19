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

package org.apache.hive.jdbc;

import java.sql.Types;
import java.util.Arrays;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Test suite for {@link HiveResultSetMetaData} class.
 */
public class TestHiveResultSetMetaData {

  @Test
  public void testGeometryColumnCrs() throws Exception {
    HiveResultSetMetaData meta = new HiveResultSetMetaData(
        Arrays.asList("g", "g_old_server", "d", "s"),
        Arrays.asList("GEOMETRY", "GEOMETRY", "DECIMAL", "STRING"),
        Arrays.asList(new JdbcColumnAttributes("EPSG:3857"), null, new JdbcColumnAttributes(10, 2), null));

    assertEquals("EPSG:3857", meta.getColumnCrs(1));
    assertEquals(Types.BINARY, meta.getColumnType(1));
    assertEquals("geometry", meta.getColumnTypeName(1));
    assertNull(meta.getColumnCrs(2));
    assertNull(meta.getColumnCrs(3));
    assertEquals(10, meta.getPrecision(3));
    assertNull(meta.getColumnCrs(4));
  }
}
