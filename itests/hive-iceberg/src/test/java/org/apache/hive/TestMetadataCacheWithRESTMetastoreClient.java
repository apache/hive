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
import org.apache.hadoop.hive.ql.metadata.events.NotificationEventPoll;
import org.apache.hadoop.hive.ql.metadata.events.TableVersionRegistry;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.hive.IcebergCatalogProperties;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * HS2 with the REST catalog as its metastore: every metastore call of HS2 goes to the REST catalog, which records
 * no notification events, so the cache by events must stay off.
 */
class TestMetadataCacheWithRESTMetastoreClient extends MetadataCacheWithRESTCatalogTestBase {
  private static final String CATALOG_NAME = "ice01";

  @Override
  HiveConf hiveConf(String restCatalogUri, Path dir) {
    HiveConf conf = new HiveConf(TestMetadataCacheWithRESTMetastoreClient.class);
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL,
        "org.apache.iceberg.hive.rest.catalog.client.HiveRESTCatalogClient");
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.CATALOG_DEFAULT, CATALOG_NAME);
    String prefix = IcebergCatalogProperties.CATALOG_CONFIG_PREFIX + CATALOG_NAME + ".";
    conf.set(prefix + CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST);
    conf.set(prefix + "uri", restCatalogUri);
    return conf;
  }

  @Override
  String tableProperties() {
    return "'format-version'='2'";
  }

  @Test
  void testCacheByEventsStaysOff() {
    // the REST client answers no event id and a placeholder for every metastore setting
    assertFalse(TableVersionRegistry.get().isEnabled());
    // and serves no events, so there is no poll for the cache's consumer to fail every interval
    assertFalse(NotificationEventPoll.syncToLatest(1000), "no poll running");
  }
}
