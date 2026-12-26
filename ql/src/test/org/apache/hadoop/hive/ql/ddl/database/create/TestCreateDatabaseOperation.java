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
package org.apache.hadoop.hive.ql.ddl.database.create;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.CatalogUtil;
import org.apache.hadoop.hive.metastore.api.Catalog;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.ql.ddl.DDLOperationContext;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

class TestCreateDatabaseOperation {

  private static HiveConf newConf(String defaultCatalog) {
    HiveConf conf = new HiveConf();
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE, "/tmp/hive-warehouse");
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE_EXTERNAL, "/tmp/hive-external");
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.CATALOG_DEFAULT, defaultCatalog);
    return conf;
  }

  private static Database runOperation(DDLOperationContext context, Hive mockDb, CreateDatabaseDesc desc)
      throws Exception {
    try (MockedStatic<SessionState> sessionState = mockStatic(SessionState.class)) {
      sessionState.when(SessionState::get).thenReturn(null);
      sessionState.when(SessionState::getUserFromAuthenticator).thenReturn("test_user");
      new CreateDatabaseOperation(context, desc).execute();
    }
    ArgumentCaptor<Database> captor = ArgumentCaptor.forClass(Database.class);
    verify(mockDb).createDatabase(captor.capture(), eq(false));
    return captor.getValue();
  }

  private static HiveException runOperationExpectingFailure(DDLOperationContext context, CreateDatabaseDesc desc) {
    try (MockedStatic<SessionState> sessionState = mockStatic(SessionState.class)) {
      sessionState.when(SessionState::get).thenReturn(null);
      sessionState.when(SessionState::getUserFromAuthenticator).thenReturn("test_user");
      return assertThrows(HiveException.class, () -> new CreateDatabaseOperation(context, desc).execute());
    }
  }

  @Test
  void testConfiguredDefaultNonHiveCatalogUsesCatalogLocation() throws Exception {
    HiveConf conf = newConf("other");
    DDLOperationContext context = mock(DDLOperationContext.class);
    Hive mockDb = mock(Hive.class);
    when(context.getConf()).thenReturn(conf);
    when(context.getDb()).thenReturn(mockDb);
    when(mockDb.getCatalog("other")).thenReturn(new Catalog("other", "/tmp/catalog-root"));

    CreateDatabaseDesc desc = new CreateDatabaseDesc(
        "other", "testdb", null, null, null, false, Collections.emptyMap());
    Database database = runOperation(context, mockDb, desc);

    assertEquals("other", database.getCatalogName());
    assertEquals(Utilities.getQualifiedPath(conf, new Path("/tmp/catalog-root/testdb.db")),
        database.getLocationUri());
  }

  @Test
  void testMissingCatalogUsesConfiguredDefaultCatalog() throws Exception {
    HiveConf conf = newConf("other");
    DDLOperationContext context = mock(DDLOperationContext.class);
    Hive mockDb = mock(Hive.class);
    when(context.getConf()).thenReturn(conf);
    when(context.getDb()).thenReturn(mockDb);
    when(mockDb.getCatalog("other")).thenReturn(new Catalog("other", "/tmp/catalog-root"));

    CreateDatabaseDesc desc = new CreateDatabaseDesc(
        null, "testdb", null, null, null, false, Collections.emptyMap());
    Database database = runOperation(context, mockDb, desc);

    assertEquals("other", database.getCatalogName());
    assertEquals(Utilities.getQualifiedPath(conf, new Path("/tmp/catalog-root/testdb.db")),
        database.getLocationUri());
  }

  @Test
  void testExplicitCatalogIsNotReplacedByConfiguredDefault() throws Exception {
    HiveConf conf = newConf("cat_a");
    DDLOperationContext context = mock(DDLOperationContext.class);
    Hive mockDb = mock(Hive.class);
    when(context.getConf()).thenReturn(conf);
    when(context.getDb()).thenReturn(mockDb);
    when(mockDb.getCatalog("cat_b")).thenReturn(new Catalog("cat_b", "/tmp/cat_b"));

    CreateDatabaseDesc desc = new CreateDatabaseDesc(
        "cat_b", "testdb", null, null, null, false, Collections.emptyMap());
    Database database = runOperation(context, mockDb, desc);

    assertEquals("cat_b", database.getCatalogName());
    assertEquals(Utilities.getQualifiedPath(conf, new Path("/tmp/cat_b/testdb.db")),
        database.getLocationUri());
  }

  @Test
  void testCatalogClientWithoutCatalogMetadataLeavesLocationUnset() throws Exception {
    HiveConf conf = newConf("ice01");
    DDLOperationContext context = mock(DDLOperationContext.class);
    Hive mockDb = mock(Hive.class);
    when(context.getConf()).thenReturn(conf);
    when(context.getDb()).thenReturn(mockDb);
    when(mockDb.getCatalog("ice01")).thenThrow(new HiveException(
        new UnsupportedOperationException("MetaStore client does not support fetching catalogs")));

    CreateDatabaseDesc desc = new CreateDatabaseDesc(
        "ice01", "ice_rest", null, null, null, false, Collections.emptyMap());
    Database database = runOperation(context, mockDb, desc);

    assertEquals("ice01", database.getCatalogName());
    assertFalse(database.isSetLocationUri());
    assertFalse(database.isSetManagedLocationUri());
  }

  @Test
  void testExternalCatalogRejectsLocalDatabase() throws Exception {
    HiveConf conf = newConf("external_hive");
    DDLOperationContext context = mock(DDLOperationContext.class);
    Hive mockDb = mock(Hive.class);
    when(context.getConf()).thenReturn(conf);
    when(context.getDb()).thenReturn(mockDb);
    Catalog catalog = new Catalog("external_hive", "");
    catalog.setParameters(Collections.singletonMap(CatalogUtil.TYPE, "hive"));
    when(mockDb.getCatalog("external_hive")).thenReturn(catalog);

    CreateDatabaseDesc desc = new CreateDatabaseDesc(
        "external_hive", "testdb", null, null, null, false, Collections.emptyMap());
    HiveException e = runOperationExpectingFailure(context, desc);
    assertTrue(e.getMessage().contains("does not support local database locations"));
  }
}
