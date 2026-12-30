/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iceberg.mr.hive.test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.MetaStoreTestUtils;
import org.apache.hadoop.hive.metastore.ServletSecurity.AuthType;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.hadoop.hive.metastore.security.HadoopThriftAuthBridge;
import org.apache.hadoop.hive.ql.security.authorization.plugin.metastore.HiveMetaStoreAuthorizer;
import org.apache.iceberg.rest.StrictNamespaceHMSCatalogFactory;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Embedded HMS + Iceberg REST catalog using {@link StrictNamespaceHMSCatalogFactory} (Glue-like nested
 * namespace rejection, no metadata-table cache interception).
 */
public class StrictGlueLikeRestCatalogExtension implements BeforeAllCallback, AfterAllCallback {
  private static final Logger LOG = LoggerFactory.getLogger(StrictGlueLikeRestCatalogExtension.class);

  private Path warehouseDir;
  private int hmsPort = -1;
  private int restPort = -1;

  @Override
  public void beforeAll(ExtensionContext context) throws Exception {
    Configuration conf = MetastoreConf.newMetastoreConf();
    MetastoreConf.setVar(conf, ConfVars.CATALOG_SERVLET_AUTH, AuthType.NONE.name());
    MetastoreConf.setVar(conf, ConfVars.CATALOG_SERVLET_FACTORY, StrictNamespaceHMSCatalogFactory.class.getName());
    MetastoreConf.setLongVar(conf, ConfVars.ICEBERG_CATALOG_CACHE_EXPIRY, 0L);

    MetaStoreTestUtils.setConfForStandloneMode(conf);
    conf.set("metastore.in.test.iceberg.catalog.servlet.id", UUID.randomUUID().toString());

    String uniqueTestKey = String.format("StrictGlueLikeRestCatalog_%s", UUID.randomUUID());
    warehouseDir = Path.of(MetaStoreTestUtils.getTestWarehouseDir(uniqueTestKey));
    Files.createDirectories(warehouseDir);
    System.setProperty("derby.stream.error.file",
        warehouseDir.resolve("derby.log").toAbsolutePath().toString());
    String jdbcUrl = String.format("jdbc:derby:memory:%s;create=true",
        warehouseDir.resolve("metastore_db").toAbsolutePath());
    MetastoreConf.setVar(conf, ConfVars.CONNECT_URL_KEY, jdbcUrl);
    String managedPath = warehouseDir.resolve("managed").toAbsolutePath().toString();
    MetastoreConf.setVar(conf, ConfVars.WAREHOUSE, managedPath);
    String externalPath = warehouseDir.resolve("external").toAbsolutePath().toString();
    MetastoreConf.setVar(conf, ConfVars.WAREHOUSE_EXTERNAL, externalPath);
    conf.set(HiveConf.ConfVars.HIVE_METASTORE_WAREHOUSE_EXTERNAL.varname, externalPath);

    MetastoreConf.setVar(conf, ConfVars.SCHEMA_INFO_CLASS, IcebergHandlerRESTCatalogSchemaInfo.class.getName());
    MetastoreConf.setBoolVar(conf, ConfVars.ICEBERG_CATALOG_UNIQUE_TABLE_LOCATION, true);
    MetastoreConf.setVar(conf, ConfVars.HIVE_AUTHORIZATION_MANAGER,
        "org.apache.iceberg.hive.MockHiveAuthorizerFactory");
    MetastoreConf.setVar(conf, ConfVars.PRE_EVENT_LISTENERS, HiveMetaStoreAuthorizer.class.getName());

    for (int i = 0; i < MetaStoreTestUtils.RETRY_COUNT; i++) {
      try {
        restPort = MetaStoreTestUtils.findFreePort();
        MetastoreConf.setLongVar(conf, ConfVars.CATALOG_SERVLET_PORT, restPort);
        hmsPort = MetaStoreTestUtils.startMetaStoreWithRetry(HadoopThriftAuthBridge.getBridge(), conf,
            true, false, false, false);
        break;
      } catch (Exception e) {
        LOG.error("Failed to start strict REST catalog server (port={})", restPort, e);
        if (i == MetaStoreTestUtils.RETRY_COUNT - 1) {
          throw e;
        }
      }
    }
    LOG.info("Strict Glue-like REST catalog: HMS port={}, REST port={}", hmsPort, restPort);
  }

  @Override
  public void afterAll(ExtensionContext context) {
    MetaStoreTestUtils.close(hmsPort);
  }

  public String getRestEndpoint() {
    return String.format("http://localhost:%d/iceberg", restPort);
  }
}
