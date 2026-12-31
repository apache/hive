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
package org.apache.hadoop.hive.common;

import org.junit.Assert;
import org.junit.Test;

public class TestTableName {
  @Test
  public void fullName() {
    TableName name = new TableName("cat", "db", "t");
    Assert.assertEquals("cat", name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("t", name.getTable());
    Assert.assertEquals("cat.db.t", name.toString());
    Assert.assertEquals("db.t", name.getDbTable());
  }

  @Test
  public void fullNameWithMetaTable() {
    TableName name = new TableName("cat", "db", "t", "meta");
    Assert.assertEquals("cat", name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("t", name.getTable());
    Assert.assertEquals("meta", name.getTableMetaRef());
    Assert.assertEquals("cat.db.t", name.toString());
    Assert.assertEquals("db.t", name.getDbTable());
  }

  @Test
  public void fromString() {
    TableName name = TableName.fromString("cat.db.tab", null, null, null);
    Assert.assertEquals("cat", name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("tab", name.getTable());

    name = TableName.fromString("db.tab", "cat", null, null);
    Assert.assertEquals("cat", name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("tab", name.getTable());

    name = TableName.fromString("tab", "cat", "db", null);
    Assert.assertEquals("cat", name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("tab", name.getTable());

    name = TableName.fromString("tab", "cat", "db", "metatable");
    Assert.assertEquals("cat", name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("tab", name.getTable());
    Assert.assertEquals("metatable", name.getTableMetaRef());

    try {
      TableName.fromString(null, null, null, null);
      Assert.fail("Name can't be null");
    } catch (IllegalArgumentException e) {
      Assert.assertTrue(true);
    }
  }

  @Test
  public void fromStringWithMetadataTableRef() {
    TableName name = TableName.fromString("db.tab.files", null, null, null);
    Assert.assertNull(name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("tab", name.getTable());
    Assert.assertEquals("files", name.getTableMetaRef());

    name = TableName.fromString("db.tab.SNAPSHOTS", null, null, null);
    Assert.assertNull(name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("tab", name.getTable());
    Assert.assertEquals("SNAPSHOTS", name.getTableMetaRef());

    name = TableName.fromString("cat.db.tab.files", null, null, null);
    Assert.assertEquals("cat", name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("tab", name.getTable());
    Assert.assertEquals("files", name.getTableMetaRef());

    name = TableName.fromString("cat.db.tab.branch_x", null, null, null);
    Assert.assertEquals("cat", name.getCat());
    Assert.assertEquals("db", name.getDb());
    Assert.assertEquals("tab", name.getTable());
    Assert.assertEquals("branch_x", name.getTableMetaRef());

    Assert.assertThrows(IllegalArgumentException.class,
        () -> TableName.fromString("cat.db.tab.files.extra", null, null, null));
  }

  @Test
  public void metadataTableRefClassification() {
    Assert.assertTrue(TableName.isTableMetaRef("files"));
    Assert.assertTrue(TableName.isTableMetaRef("ALL_FILES"));
    Assert.assertTrue(TableName.isTableMetaRef("metadata_log_entries"));
    Assert.assertTrue(TableName.isTableMetaRef("branch_main"));
    Assert.assertTrue(TableName.isTableMetaRef("tag_v1"));
    Assert.assertFalse(TableName.isTableMetaRef("table"));
    Assert.assertFalse(TableName.isTableMetaRef(null));
  }

  @Test
  public void testNotEmptyDbTable() {
    TableName name = new TableName("cat", "db", "t");
    Assert.assertEquals("db.t", name.getNotEmptyDbTable());

    name = new TableName("cat", null, "t");
    Assert.assertEquals("t", name.getNotEmptyDbTable());

    name = new TableName("cat", "", "t");
    Assert.assertEquals("t", name.getNotEmptyDbTable());
  }
}
