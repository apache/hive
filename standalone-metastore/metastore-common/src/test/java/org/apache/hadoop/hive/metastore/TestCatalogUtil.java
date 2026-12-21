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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hive.metastore;

import java.util.Collections;
import java.util.Locale;

import org.apache.hadoop.hive.metastore.api.Catalog;
import org.junit.Assert;
import org.junit.Test;

public class TestCatalogUtil {

  @Test
  public void testCatalogTypesAndDefaults() {
    Assert.assertTrue(CatalogUtil.isValidCatalogType("native"));
    Assert.assertTrue(CatalogUtil.isValidCatalogType("hive"));
    Assert.assertTrue(CatalogUtil.isValidCatalogType("jdbc"));
    Assert.assertTrue(CatalogUtil.isValidCatalogType(" JDBC "));
    Assert.assertFalse(CatalogUtil.isValidCatalogType(null));
    Assert.assertFalse(CatalogUtil.isValidCatalogType(" "));
    Assert.assertFalse(CatalogUtil.isValidCatalogType("iceberg"));
    Assert.assertFalse(CatalogUtil.isValidCatalogType("bogus"));

    Assert.assertEquals("native", CatalogUtil.normalizeCatalogType(null));
    Assert.assertEquals("native", CatalogUtil.normalizeCatalogType(" "));
    Assert.assertEquals("native", CatalogUtil.normalizeCatalogType("NATIVE"));
    Assert.assertEquals("hive", CatalogUtil.normalizeCatalogType("HIVE"));
    Assert.assertEquals("jdbc", CatalogUtil.normalizeCatalogType("JDBC"));
    Assert.assertEquals(CatalogUtil.CatalogType.NATIVE, CatalogUtil.getCatalogType((String) null));
    Assert.assertEquals(CatalogUtil.CatalogType.HIVE, CatalogUtil.getCatalogType("hive"));
    Assert.assertEquals(CatalogUtil.CatalogType.JDBC, CatalogUtil.getCatalogType("jdbc"));

    Catalog catalog = new Catalog("test_catalog", "");
    Assert.assertTrue(CatalogUtil.isNativeCatalog(catalog));
    catalog.setParameters(Collections.singletonMap(CatalogUtil.TYPE, "JDBC"));
    Assert.assertFalse(CatalogUtil.isNativeCatalog(catalog));
    Assert.assertEquals(CatalogUtil.CatalogType.JDBC, CatalogUtil.getCatalogType(catalog));

    CatalogUtil.validateCatalogLocation("native", "/tmp/native_catalog");
    CatalogUtil.validateCatalogLocation("hive", null);
    CatalogUtil.validateCatalogLocation("jdbc", "");
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.validateCatalogLocation("native", ""));
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.validateCatalogLocation("hive", "/tmp/hive_catalog"));
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.validateCatalogLocation("jdbc", "/tmp/jdbc_catalog"));
  }

  @Test
  public void testCatalogTypeNormalizationIsLocaleIndependent() {
    Locale originalLocale = Locale.getDefault();
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"));
      Assert.assertTrue(CatalogUtil.isValidCatalogType("native"));
      Assert.assertTrue(CatalogUtil.isValidCatalogType("hive"));
      Assert.assertTrue(CatalogUtil.isValidCatalogType("jdbc"));
      Assert.assertFalse(CatalogUtil.isValidCatalogType("bogus"));
      Assert.assertEquals("native", CatalogUtil.normalizeCatalogType("NATIVE"));
      Assert.assertEquals("hive", CatalogUtil.normalizeCatalogType("HIVE"));
      Assert.assertEquals("jdbc", CatalogUtil.normalizeCatalogType("JDBC"));
    } finally {
      Locale.setDefault(originalLocale);
    }
  }

  @Test
  public void testDefaultCatalogNameAndHiveCatalogTypeAreIndependent() {
    Catalog defaultCatalog = new Catalog(Warehouse.DEFAULT_CATALOG_NAME, "/tmp/warehouse");
    Assert.assertEquals(CatalogUtil.CatalogType.NATIVE, CatalogUtil.getCatalogType(defaultCatalog));

    Catalog remoteHiveCatalog = new Catalog("remote_hive", "");
    remoteHiveCatalog.setParameters(Collections.singletonMap(CatalogUtil.TYPE, "hive"));
    Assert.assertEquals(CatalogUtil.CatalogType.HIVE, CatalogUtil.getCatalogType(remoteHiveCatalog));
  }
}
