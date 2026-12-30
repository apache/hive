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

package org.apache.iceberg.mr.hive;

import java.util.List;
import java.util.Map;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.hive.IcebergCatalogProperties;
import org.apache.iceberg.mr.hive.test.StrictGlueLikeRestCatalogExtension;
import org.apache.iceberg.mr.hive.test.TestHiveShell;
import org.apache.iceberg.mr.hive.test.utils.HiveIcebergStorageHandlerTestUtils;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end check: querying an Iceberg metadata table through HS2 when the session uses a REST catalog
 * that rejects nested namespaces ({@link org.apache.iceberg.rest.StrictNamespaceHMSCatalogFactory}).
 */
class TestStrictRestCatalogMetadataTableQuery {

  private static final String CATALOG_NAME = "ice01";
  private static final String REST_CATALOG_PREFIX =
      String.format("%s%s.", IcebergCatalogProperties.CATALOG_CONFIG_PREFIX, CATALOG_NAME);

  @RegisterExtension
  static final StrictGlueLikeRestCatalogExtension REST_SERVER = new StrictGlueLikeRestCatalogExtension();

  private TestHiveShell shell;

  @AfterEach
  void after() throws Exception {
    if (shell != null) {
      shell.stop();
      shell = null;
    }
  }

  @Test
  void selectSnapshotsMetadataTableThroughStrictGlueLikeRestCatalog() {
    shell = HiveIcebergStorageHandlerTestUtils.shell(strictRestClientConf());
    shell.executeStatement("create table strict_rest_src (id int) stored by iceberg");
    shell.executeStatement("insert into strict_rest_src values (1), (2)");

    List<Object[]> rows =
        shell.executeStatement("select snapshot_id from default.strict_rest_src.snapshots");
    assertThat(rows).isNotEmpty();
  }

  private static Map<String, String> strictRestClientConf() {
    Map<String, String> conf = Maps.newHashMap();
    conf.put(ConfVars.METASTORE_CLIENT_IMPL.getVarname(),
        "org.apache.iceberg.hive.rest.catalog.client.HiveRESTCatalogClient");
    conf.put(ConfVars.CATALOG_DEFAULT.getVarname(), CATALOG_NAME);
    conf.put(REST_CATALOG_PREFIX + "uri", REST_SERVER.getRestEndpoint());
    conf.put(REST_CATALOG_PREFIX + CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST);
    conf.put(HiveConf.ConfVars.HIVE_AUTHORIZATION_ENABLED.varname, "false");
    conf.put(HiveConf.ConfVars.HIVE_AUTHORIZATION_MANAGER.varname,
        "org.apache.hadoop.hive.ql.security.authorization.plugin.sqlstd.SQLStdConfOnlyAuthorizerFactory");
    return conf;
  }
}
