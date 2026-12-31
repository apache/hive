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

import java.util.Collections;
import java.util.List;

import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestTableGeometryColumns {

  private static List<FieldSchema> column(String type) {
    return List.of(new FieldSchema("c", type, null));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "geometry",
      "geometry('EPSG:4326')",
      "array<geometry>",
      "map<string,geometry('EPSG:3857')>",
      "map<geometry,int>",
      "struct<id:int,g:geometry('EPSG:3857')>",
      "uniontype<int,geometry>",
      "array<struct<g:map<string,geometry>>>"})
  void testGeometryIsRejectedInNonIcebergTables(String type) {
    HiveException e = assertThrows(HiveException.class,
        () -> Table.validateColumns(column(type), Collections.emptyList(), false));
    assertTrue(e.getMessage().contains("not supported in non-Iceberg tables"), e.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"geometry", "array<geometry>", "struct<g:geometry('EPSG:3857')>"})
  void testGeometryIsAllowedInIcebergTables(String type) {
    assertDoesNotThrow(() -> Table.validateColumns(column(type), Collections.emptyList(), true));
  }

  @ParameterizedTest
  @ValueSource(strings = {"binary", "struct<geometry:binary>", "map<string,struct<geometry_id:int>>"})
  void testOtherTypesAreAllowedInNonIcebergTables(String type) {
    assertDoesNotThrow(() -> Table.validateColumns(column(type), Collections.emptyList(), false));
  }
}
