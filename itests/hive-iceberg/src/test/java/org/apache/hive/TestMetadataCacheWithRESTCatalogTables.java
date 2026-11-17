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

package org.apache.hive;

import java.nio.file.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.ql.metadata.events.TableVersionRegistry;
import org.apache.hive.hcatalog.listener.DbNotificationListener;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.hive.IcebergCatalogProperties;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * HS2 with its own metastore, which records notification events, and an Iceberg table that lives in a REST
 * catalog: the metastore has a row for it, but the commits to the catalog do not reach the metastore. The cache by
 * events is on and may cache that row; what the query reads of the table comes from the catalog all the same.
 */
class TestMetadataCacheWithRESTCatalogTables extends MetadataCacheWithRESTCatalogTestBase {
  private static final String CATALOG_NAME = "polaris";

  @Override
  HiveConf hiveConf(String restCatalogUri, Path dir) {
    HiveConf conf = new HiveConf(TestMetadataCacheWithRESTCatalogTables.class);
    // an embedded metastore of this test only
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.THRIFT_URIS, "");
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.CONNECT_URL_KEY,
        "jdbc:derby:memory:" + dir.resolve("metastore_db") + ";create=true");
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.AUTO_CREATE_ALL, true);
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.SCHEMA_VERIFICATION, false);
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE, dir.resolve("managed").toString());
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE_EXTERNAL, dir.resolve("external").toString());
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.TRANSACTIONAL_EVENT_LISTENERS,
        DbNotificationListener.class.getName());
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.EVENT_DB_NOTIFICATION_API_AUTH, false);

    String prefix = IcebergCatalogProperties.CATALOG_CONFIG_PREFIX + CATALOG_NAME + ".";
    conf.set(prefix + CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST);
    conf.set(prefix + "uri", restCatalogUri);
    return conf;
  }

  @Override
  String tableProperties() {
    return "'format-version'='2', '" + IcebergCatalogProperties.CATALOG_NAME + "'='" + CATALOG_NAME + "'";
  }

  @Test
  void testCacheByEventsIsOn() {
    // so that the other tests show the catalog is asked although the metastore row may be cached
    assertTrue(TableVersionRegistry.get().isEnabled());
  }
}
