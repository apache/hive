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

import java.util.Collections;
import java.util.Locale;

import org.apache.hadoop.hive.metastore.api.Catalog;
import org.junit.Assert;
import org.junit.Test;

public class TestCatalogUtil {

  @Test
  public void testCatalogTypesAndDefaults() {
    Assert.assertTrue(CatalogUtil.isValidCatalogType("hive"));
    Assert.assertTrue(CatalogUtil.isValidCatalogType("jdbc"));
    Assert.assertTrue(CatalogUtil.isValidCatalogType(" JDBC "));
    Assert.assertFalse(CatalogUtil.isValidCatalogType("native"));
    Assert.assertFalse(CatalogUtil.isValidCatalogType(null));
    Assert.assertFalse(CatalogUtil.isValidCatalogType(" "));
    Assert.assertFalse(CatalogUtil.isValidCatalogType("iceberg"));
    Assert.assertFalse(CatalogUtil.isValidCatalogType("bogus"));

    Assert.assertEquals("hive", CatalogUtil.normalizeCatalogType(null));
    Assert.assertEquals("hive", CatalogUtil.normalizeCatalogType(" "));
    Assert.assertEquals("hive", CatalogUtil.normalizeCatalogType("HIVE"));
    Assert.assertEquals("jdbc", CatalogUtil.normalizeCatalogType("JDBC"));
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.normalizeCatalogType("NATIVE"));
    Assert.assertEquals(CatalogUtil.CatalogType.HIVE, CatalogUtil.getCatalogType((String) null));
    Assert.assertEquals(CatalogUtil.CatalogType.HIVE, CatalogUtil.getCatalogType("hive"));
    Assert.assertEquals(CatalogUtil.CatalogType.JDBC, CatalogUtil.getCatalogType("jdbc"));

    Catalog localHiveCatalog = new Catalog("local_catalog", "/tmp/local_catalog");
    Assert.assertEquals(CatalogUtil.CatalogType.HIVE, CatalogUtil.getCatalogType(localHiveCatalog));
    Assert.assertFalse(CatalogUtil.isExternalCatalog(localHiveCatalog));

    Catalog externalHiveCatalog = new Catalog("external_hive", "");
    externalHiveCatalog.setParameters(Collections.singletonMap(CatalogUtil.TYPE, "HIVE"));
    Assert.assertEquals(CatalogUtil.CatalogType.HIVE, CatalogUtil.getCatalogType(externalHiveCatalog));
    Assert.assertTrue(CatalogUtil.isExternalCatalog(externalHiveCatalog));

    Catalog jdbcCatalog = new Catalog("jdbc_catalog", "");
    jdbcCatalog.setParameters(Collections.singletonMap(CatalogUtil.TYPE, "JDBC"));
    Assert.assertEquals(CatalogUtil.CatalogType.JDBC, CatalogUtil.getCatalogType(jdbcCatalog));
    Assert.assertTrue(CatalogUtil.isExternalCatalog(jdbcCatalog));

    CatalogUtil.validateCatalogLocation("hive", "/tmp/local_catalog");
    CatalogUtil.validateCatalogLocation("hive", null);
    CatalogUtil.validateCatalogLocation("hive", "");
    CatalogUtil.validateCatalogLocation("jdbc", null);
    CatalogUtil.validateCatalogLocation("jdbc", "");
    CatalogUtil.validateCatalogLocation("hive", false, "/tmp/local_catalog");
    CatalogUtil.validateCatalogLocation("hive", true, "");
    CatalogUtil.validateCatalogLocation("jdbc", true, "");
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.validateCatalogLocation("jdbc", "/tmp/jdbc_catalog"));
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.validateCatalogLocation("hive", false, ""));
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.validateCatalogLocation("jdbc", false, ""));
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.validateCatalogLocation("hive", true, "/tmp/external_hive"));
    Assert.assertThrows(IllegalArgumentException.class,
        () -> CatalogUtil.validateCatalogLocation("jdbc", true, "/tmp/external_jdbc"));
  }

  @Test
  public void testCatalogTypeNormalizationIsLocaleIndependent() {
    Locale originalLocale = Locale.getDefault();
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"));
      Assert.assertTrue(CatalogUtil.isValidCatalogType("hive"));
      Assert.assertTrue(CatalogUtil.isValidCatalogType("jdbc"));
      Assert.assertFalse(CatalogUtil.isValidCatalogType("native"));
      Assert.assertFalse(CatalogUtil.isValidCatalogType("bogus"));
      Assert.assertEquals("hive", CatalogUtil.normalizeCatalogType("HIVE"));
      Assert.assertEquals("jdbc", CatalogUtil.normalizeCatalogType("JDBC"));
    } finally {
      Locale.setDefault(originalLocale);
    }
  }

  @Test
  public void testDefaultCatalogNameAndHiveCatalogTypeAreIndependent() {
    Catalog defaultCatalog = new Catalog(Warehouse.DEFAULT_CATALOG_NAME, "/tmp/warehouse");
    Assert.assertEquals(CatalogUtil.CatalogType.HIVE, CatalogUtil.getCatalogType(defaultCatalog));
    Assert.assertFalse(CatalogUtil.isExternalCatalog(defaultCatalog));

    Catalog remoteHiveCatalog = new Catalog("remote_hive", "");
    remoteHiveCatalog.setParameters(Collections.singletonMap(CatalogUtil.TYPE, "hive"));
    Assert.assertEquals(CatalogUtil.CatalogType.HIVE, CatalogUtil.getCatalogType(remoteHiveCatalog));
    Assert.assertTrue(CatalogUtil.isExternalCatalog(remoteHiveCatalog));
  }
}
