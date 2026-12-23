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
package org.apache.hadoop.hive.metastore.client;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hive.metastore.CatalogUtil;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.MetaStoreTestUtils;
import org.apache.hadoop.hive.metastore.Warehouse;
import org.apache.hadoop.hive.metastore.annotation.MetastoreCheckinTest;
import org.apache.hadoop.hive.metastore.api.Catalog;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.InvalidObjectException;
import org.apache.hadoop.hive.metastore.api.InvalidOperationException;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.client.builder.CatalogBuilder;
import org.apache.hadoop.hive.metastore.client.builder.DatabaseBuilder;
import org.apache.hadoop.hive.metastore.client.builder.TableBuilder;
import org.apache.hadoop.hive.metastore.minihms.AbstractMetaStoreService;
import org.apache.thrift.TException;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.hadoop.hive.metastore.Warehouse.DEFAULT_DATABASE_NAME;

@RunWith(Parameterized.class)
@Category(MetastoreCheckinTest.class)
public class TestCatalogs extends MetaStoreClientTest {
  private static final Logger LOG = LoggerFactory.getLogger(TestCatalogs.class);
  private final AbstractMetaStoreService metaStore;
  private IMetaStoreClient client;

  public TestCatalogs(String name, AbstractMetaStoreService metaStore) throws Exception {
    this.metaStore = metaStore;
  }

  @Before
  public void setUp() throws Exception {
    // Get new client
    client = metaStore.getClient();

  }

  @After
  public void tearDown() throws Exception {
    // Drop any left over catalogs
    List<String> catalogs = client.getCatalogs();
    for (String catName : catalogs) {
      if (!catName.equalsIgnoreCase(Warehouse.DEFAULT_CATALOG_NAME)) {
        // First drop any databases in catalog. The default database owns the catalog root,
        // so drop it last.
        List<String> databases = client.getAllDatabases(catName);
        for (String db : databases) {
          if (!DEFAULT_DATABASE_NAME.equalsIgnoreCase(db)) {
            client.dropDatabase(catName, db, true, false, true);
          }
        }
        for (String db : databases) {
          if (DEFAULT_DATABASE_NAME.equalsIgnoreCase(db)) {
            client.dropDatabase(catName, db, true, false, true);
          }
        }
        client.dropCatalog(catName);
      } else {
        List<String> databases = client.getAllDatabases(catName);
        for (String db : databases) {
          if (!db.equalsIgnoreCase(DEFAULT_DATABASE_NAME)) {
            client.dropDatabase(catName, db, true, false, true);
          }
        }

      }
    }
    try {
      if (client != null) {
        try {
          client.close();
        } catch (Exception e) {
          // HIVE-19729: Shallow the exceptions based on the discussion in the Jira
        }
      }
    } finally {
      client = null;
    }
  }

  @Test
  public void catalogOperations() throws TException {
    String[] catNames = {"cat1", "cat2", "ADifferentName"};
    String[] description = {"a description", "super descriptive", null};
    String[] location = {MetaStoreTestUtils.getTestWarehouseDir("cat1"),
                         MetaStoreTestUtils.getTestWarehouseDir("cat2"),
                         MetaStoreTestUtils.getTestWarehouseDir("different")};

    for (int i = 0; i < catNames.length; i++) {
      Catalog cat = new CatalogBuilder()
          .setName(catNames[i])
          .setLocation(location[i])
          .setDescription(description[i])
          .build();
      Assert.assertEquals(CatalogUtil.DEFAULT_TYPE, cat.getParameters().get(CatalogUtil.TYPE));
      client.createCatalog(cat);
      File dir = new File(cat.getLocationUri());
      Assert.assertTrue(dir.exists() && dir.isDirectory());
    }

    for (int i = 0; i < catNames.length; i++) {
      Catalog cat = client.getCatalog(catNames[i]);
      Assert.assertTrue(catNames[i].equalsIgnoreCase(cat.getName()));
      Assert.assertEquals(description[i], cat.getDescription());
      Assert.assertEquals(location[i], cat.getLocationUri());
      Assert.assertTrue("Create time of catalog should be set", cat.isSetCreateTime());
      Assert.assertTrue("Create time of catalog should be non-zero", cat.getCreateTime() > 0);
      File dir = new File(cat.getLocationUri());
      Assert.assertTrue(dir.exists() && dir.isDirectory());

      // Make sure there's a default database associated with each catalog
      Database db = client.getDatabase(catNames[i], DEFAULT_DATABASE_NAME);
      Assert.assertEquals("file:" + cat.getLocationUri(), db.getLocationUri());
    }

    List<String> catalogs = client.getCatalogs();
    Assert.assertEquals(4, catalogs.size());
    catalogs.sort(Comparator.naturalOrder());
    List<String> expected = new ArrayList<>(catNames.length + 1);
    expected.add(Warehouse.DEFAULT_CATALOG_NAME);
    expected.addAll(Arrays.asList(catNames));
    expected.sort(Comparator.naturalOrder());
    for (int i = 0; i < catalogs.size(); i++) {
      Assert.assertTrue("Expected " + expected.get(i) + " actual " + catalogs.get(i),
          catalogs.get(i).equalsIgnoreCase(expected.get(i)));
    }


    // Update catalogs
    // Update description
    Catalog newCat = new Catalog(client.getCatalog(catNames[1]));
    String newDescription = "an even more descriptive description";
    newCat.setDescription(newDescription);
    client.alterCatalog(catNames[1], newCat);
    Catalog fetchedNewCat = client.getCatalog(catNames[1]);
    Assert.assertEquals(location[1], fetchedNewCat.getLocationUri());
    Assert.assertEquals(newDescription, fetchedNewCat.getDescription());

    for (int i = 0; i < catNames.length; i++) {
      client.dropCatalog(catNames[i]);
      File dir = new File(location[i]);
      Assert.assertFalse(dir.exists());
    }

    catalogs = client.getCatalogs();
    Assert.assertEquals(1, catalogs.size());
    Assert.assertTrue(catalogs.get(0).equalsIgnoreCase(Warehouse.DEFAULT_CATALOG_NAME));
  }

  @Test(expected = NoSuchObjectException.class)
  public void getNonExistentCatalog() throws TException {
    client.getCatalog("noSuchCatalog");
  }

  @Test(expected = InvalidObjectException.class)
  public void createCatalogWithoutLocation() throws TException {
    Catalog cat = new Catalog();
    cat.setName("no_location");
    client.createCatalog(cat);
  }

  @Test
  public void createExternalCatalogWithoutLocation() throws TException {
    for (String type : new String[] {"hive", "jdbc"}) {
      String catName = "external_" + type;
      Catalog cat = new CatalogBuilder()
          .setName(catName)
          .setType(type)
          .build();
      client.createCatalog(cat);

      Catalog fetched = client.getCatalog(catName);
      Assert.assertEquals(type, fetched.getParameters().get(CatalogUtil.TYPE));
      Assert.assertTrue(StringUtils.isBlank(fetched.getLocationUri()));
      Assert.assertTrue(client.getAllDatabases(catName).isEmpty());

      client.dropCatalog(catName);
    }
  }

  @Test(expected = InvalidObjectException.class)
  public void createJdbcCatalogWithLocation() throws TException {
    String catName = "jdbc_with_location";
    Catalog cat = new Catalog(catName, MetaStoreTestUtils.getTestWarehouseDir(catName));
    cat.setParameters(Map.of(CatalogUtil.TYPE, "JDBC"));
    client.createCatalog(cat);
  }

  @Test(expected = InvalidObjectException.class)
  public void createDatabaseInExternalCatalogRejected() throws TException {
    String catName = "external_db_catalog";
    new CatalogBuilder()
        .setName(catName)
        .setType("JDBC")
        .create(client);

    new DatabaseBuilder()
        .setName("testdb")
        .setCatalogName(catName)
        .create(client, metaStore.getConf());
  }

  @Test(expected = InvalidOperationException.class)
  public void alterChangeLocation() throws TException {
    String catName = "alter_change_location";
    new CatalogBuilder()
        .setName(catName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(catName))
        .create(client);

    Catalog newCat = client.getCatalog(catName);
    newCat.setLocationUri(MetaStoreTestUtils.getTestWarehouseDir("a_different_location"));
    client.alterCatalog(catName, newCat);
  }

  @Test
  public void alterExternalCatalogLocationRejected() throws TException {
    String catName = "external_location";
    new CatalogBuilder()
        .setName(catName)
        .setType("JDBC")
        .create(client);

    Catalog altered = client.getCatalog(catName);
    altered.setLocationUri(MetaStoreTestUtils.getTestWarehouseDir(catName));
    InvalidOperationException e = Assert.assertThrows(InvalidOperationException.class,
        () -> client.alterCatalog(catName, altered));
    Assert.assertTrue(e.getMessage().contains("does not support a location"));
  }

  @Test(expected = MetaException.class)
  @Ignore // TODO This test passes fine locally but fails on Linux, not sure why
  public void createCatalogWithBadLocation() throws TException {
    Catalog cat = new CatalogBuilder()
        .setName("goodluck")
        .setLocation("/nosuch/nosuch")
        .build();
    client.createCatalog(cat);
  }

  @Test(expected = NoSuchObjectException.class)
  public void dropNonExistentCatalog() throws TException {
    // If explicitly set to false, we expect an exception
    client.dropCatalog("noSuchCatalog", false);
    Assert.assertTrue("dropCatalog completed without throwing an exception", true);
  }

  @Test
  public void dropCatalogIfExists() throws TException {
    // With the default ifExists value of true, no exception should be thrown even if the catalog doesn't exist.
    client.dropCatalog("noSuchCatalog");
  }

  @Test(expected = MetaException.class)
  public void dropHiveCatalog() throws TException {
    client.dropCatalog(Warehouse.DEFAULT_CATALOG_NAME);
  }

  @Test(expected = InvalidOperationException.class)
  public void dropNonEmptyCatalog() throws TException {
    String catName = "toBeDropped";
    Catalog cat = new CatalogBuilder()
        .setName(catName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(catName))
        .build();
    client.createCatalog(cat);

    String dbName = "dontDropMe";
    new DatabaseBuilder()
        .setName(dbName)
        .setCatalogName(catName)
        .create(client, metaStore.getConf());

    client.dropCatalog(catName);
  }

  @Test(expected = InvalidOperationException.class)
  public void dropCatalogWithNonEmptyDefaultDb() throws TException {
    String catName = "toBeDropped2";
    new CatalogBuilder()
        .setName(catName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(catName))
        .create(client);

    new TableBuilder()
        .setTableName("not_droppable")
        .setCatName(catName)
        .addCol("cola1", "bigint")
        .create(client, metaStore.getConf());

    client.dropCatalog(catName);
  }

  @Test(expected = NoSuchObjectException.class)
  public void alterNonExistentCatalog() throws TException {
    String catName = "alter_no_such_catalog";
    Catalog cat = new CatalogBuilder()
        .setName(catName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(catName))
        .build();

    client.alterCatalog(catName, cat);
  }

  @Test
  public void createCatalogAcceptsImmutableParameters() throws TException {
    String catName = "immutable_type_params";
    Catalog cat = new CatalogBuilder()
        .setName(catName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(catName))
        .build();
    cat.setParameters(Map.of(CatalogUtil.TYPE, "HIVE"));
    client.createCatalog(cat);
    Assert.assertEquals("hive", client.getCatalog(catName).getParameters().get(CatalogUtil.TYPE));

    String emptyCatName = "empty_immutable_params";
    Catalog emptyCat = new CatalogBuilder()
        .setName(emptyCatName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(emptyCatName))
        .build();
    emptyCat.setParameters(Collections.emptyMap());
    client.createCatalog(emptyCat);
    Assert.assertEquals(CatalogUtil.normalizeCatalogType(null),
        client.getCatalog(emptyCatName).getParameters().get(CatalogUtil.TYPE));
  }

  @Test(expected = InvalidObjectException.class)
  public void createCatalogRejectsNativeType() throws TException {
    String catName = "native_type_rejected";
    Catalog cat = new CatalogBuilder()
        .setName(catName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(catName))
        .build();
    cat.setParameters(Map.of(CatalogUtil.TYPE, "NATIVE"));
    client.createCatalog(cat);
  }

  @Test
  public void alterCatalogPreservesTypeWhenOmitted() throws TException {
    String catName = "preserve_catalog_type";
    Catalog cat = new CatalogBuilder()
        .setName(catName)
        .setType("JDBC")
        .build();
    client.createCatalog(cat);

    Catalog altered = new Catalog(catName, "");
    altered.setDescription("updated description");
    client.alterCatalog(catName, altered);

    Catalog fetched = client.getCatalog(catName);
    Assert.assertEquals("updated description", fetched.getDescription());
    Assert.assertEquals("jdbc", fetched.getParameters().get(CatalogUtil.TYPE));
  }

  @Test(expected = InvalidOperationException.class)
  public void alterCatalogRejectsInvalidType() throws TException {
    String catName = "invalid_catalog_type";
    new CatalogBuilder()
        .setName(catName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(catName))
        .create(client);

    Catalog altered = client.getCatalog(catName);
    Map<String, String> parameters = new HashMap<>(altered.getParameters());
    parameters.put(CatalogUtil.TYPE, "bogus");
    altered.setParameters(parameters);
    client.alterCatalog(catName, altered);
  }

  @Test
  public void alterCatalogRejectsTypeChange() throws TException {
    String localCatName = "local_type_immutable";
    new CatalogBuilder()
        .setName(localCatName)
        .setLocation(MetaStoreTestUtils.getTestWarehouseDir(localCatName))
        .create(client);
    Catalog alteredLocal = client.getCatalog(localCatName);
    Map<String, String> localParams = new HashMap<>(alteredLocal.getParameters());
    localParams.put(CatalogUtil.TYPE, "jdbc");
    alteredLocal.setParameters(localParams);
    Assert.assertThrows(InvalidOperationException.class,
        () -> client.alterCatalog(localCatName, alteredLocal));
    Assert.assertEquals("hive",
        client.getCatalog(localCatName).getParameters().get(CatalogUtil.TYPE));

    String externalCatName = "external_type_immutable";
    new CatalogBuilder()
        .setName(externalCatName)
        .setType("HIVE")
        .create(client);
    Catalog alteredExternal = client.getCatalog(externalCatName);
    Map<String, String> externalParams = new HashMap<>(alteredExternal.getParameters());
    externalParams.put(CatalogUtil.TYPE, "jdbc");
    alteredExternal.setParameters(externalParams);
    Assert.assertThrows(InvalidOperationException.class,
        () -> client.alterCatalog(externalCatName, alteredExternal));
    Assert.assertEquals("hive",
        client.getCatalog(externalCatName).getParameters().get(CatalogUtil.TYPE));
  }

  @Test
  public void dropDefaultDatabaseWithSiblingsRejected() throws TException {
    String catName = "drop_default_with_siblings";
    String location = MetaStoreTestUtils.getTestWarehouseDir(catName);
    new CatalogBuilder()
        .setName(catName)
        .setLocation(location)
        .create(client);
    new DatabaseBuilder()
        .setName("sibling")
        .setCatalogName(catName)
        .create(client, metaStore.getConf());

    try {
      client.dropDatabase(catName, DEFAULT_DATABASE_NAME, true, false, true);
      Assert.fail("Expected dropping the default database with siblings to fail");
    } catch (InvalidOperationException e) {
      Assert.assertTrue(client.getAllDatabases(catName).contains("sibling"));
      Assert.assertTrue(new File(location).exists());
    }
  }

  @Test(expected = InvalidOperationException.class)
  public void alterChangeName() throws TException {
    String catName = "alter_change_name";
    String location = MetaStoreTestUtils.getTestWarehouseDir(catName);
    String description = "I have a bad feeling about this";
    new CatalogBuilder()
        .setName(catName)
        .setLocation(location)
        .setDescription(description)
        .create(client);

    Catalog newCat = client.getCatalog(catName);
    newCat.setName("you_may_call_me_tim");
    client.alterCatalog(catName, newCat);
  }
}
