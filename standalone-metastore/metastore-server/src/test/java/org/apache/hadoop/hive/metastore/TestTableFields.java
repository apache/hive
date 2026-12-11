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
package org.apache.hadoop.hive.metastore;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.hive.metastore.annotation.MetastoreUnitTest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.client.builder.GetTableProjectionsSpecBuilder;
import org.apache.hadoop.hive.metastore.model.MTable;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * Tests the single table parameter projection fields of {@link TableFields}.
 */
@Category(MetastoreUnitTest.class)
public class TestTableFields {

  @Test
  public void testParameterFieldMapsToJdoMapGet() throws MetaException {
    List<String> fields = Arrays.asList("tableName", "parameters.metadata_location");
    Assert.assertEquals(Arrays.asList("tableName", "parameters.get(\"metadata_location\")"),
        TableFields.getMFieldNames(fields));
  }

  @Test
  public void testMultiValuedFieldDisablesProjection() throws MetaException {
    Assert.assertNull(TableFields.getMFieldNames(Arrays.asList("parameters.metadata_location", "parameters")));
    Assert.assertNull(TableFields.getMFieldNames(Arrays.asList("parameters.metadata_location", "sd.cols.name")));
  }

  @Test
  public void testParameterFieldNotProjectedWhenNullsAreEmptyStrings() throws MetaException {
    // A projected parameter cannot tell an absent key from a SQL NULL value: when null values must be
    // reported as empty strings, the whole table is fetched instead.
    List<String> withParameter = Arrays.asList("tableName", "parameters.metadata_location");
    Assert.assertNull(TableFields.getMFieldNames(withParameter, true));
    Assert.assertNotNull(TableFields.getMFieldNames(withParameter, false));
    Assert.assertEquals(Arrays.asList("tableName", "owner"),
        TableFields.getMFieldNames(Arrays.asList("tableName", "owner"), true));
  }

  @Test
  public void testInvalidParameterKeyIsRejected() {
    for (String field : Arrays.asList("parameters.", "parameters.a\"b", "parameters.a b")) {
      try {
        TableFields.getMFieldNames(Collections.singletonList(field));
        Assert.fail("Expected an invalid field: " + field);
      } catch (MetaException expected) {
        Assert.assertTrue(expected.getMessage(), expected.getMessage().startsWith(TableFields.INVALID_FIELDS_MESSAGE));
      }
    }
  }

  @Test
  public void testSetProjectedField() throws MetaException {
    MTable mtable = new MTable();
    TableFields.setProjectedField(mtable, "tableName", "t");
    TableFields.setProjectedField(mtable, "parameters.get(\"metadata_location\")", "s3://m.json");
    TableFields.setProjectedField(mtable, "parameters.get(\"table_type\")", null);
    Assert.assertEquals("t", mtable.getTableName());
    Assert.assertEquals(Collections.singletonMap("metadata_location", "s3://m.json"), mtable.getParameters());
  }

  @Test
  public void testBuilderIncludeParameter() {
    Assert.assertEquals(Collections.singletonList("parameters.metadata_location"),
        new GetTableProjectionsSpecBuilder().includeParameter("metadata_location").build().getFieldList());
    for (String key : Arrays.asList(null, "", "a\"b", "a b")) {
      try {
        new GetTableProjectionsSpecBuilder().includeParameter(key);
        Assert.fail("Expected an invalid key: " + key);
      } catch (IllegalArgumentException expected) {
        // expected
      }
    }
  }
}
