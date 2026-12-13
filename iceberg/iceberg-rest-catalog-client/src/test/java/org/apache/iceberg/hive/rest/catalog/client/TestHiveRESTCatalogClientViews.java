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

package org.apache.iceberg.hive.rest.catalog.client;

import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.view.View;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

/**
 * {@link HiveRESTCatalogClient} does not trust the view properties a REST catalog reports: a view is always
 * authorized on its underlying tables, and has no owner.
 */
class TestHiveRESTCatalogClientViews {
  private static final String CATALOG = "hive";

  private MockedStatic<CatalogUtil> catalogUtil;
  private RESTCatalog restCatalog;
  private HiveRESTCatalogClient client;

  @BeforeEach
  void before() {
    restCatalog = Mockito.mock(RESTCatalog.class);
    Mockito.doReturn(CATALOG).when(restCatalog).name();
    Mockito.doThrow(new NoSuchTableException("not a table")).when(restCatalog).loadTable(any());
    catalogUtil = Mockito.mockStatic(CatalogUtil.class);
    catalogUtil.when(() -> CatalogUtil.buildIcebergCatalog(any(), any(), any())).thenReturn(restCatalog);
    Configuration conf = new Configuration();
    conf.set("iceberg.catalog", CATALOG);
    conf.set("iceberg.catalog." + CATALOG + ".uri", "http://localhost");
    client = new HiveRESTCatalogClient(conf);
  }

  @AfterEach
  void after() {
    catalogUtil.close();
  }

  private Table loadView(Map<String, String> properties) throws Exception {
    View view = Mockito.mock(View.class);
    Mockito.doReturn(properties).when(view).properties();
    Mockito.doReturn(view).when(restCatalog).loadView(any());
    GetTableRequest request = new GetTableRequest("db", "v");
    request.setCatName(CATALOG);
    return client.getTable(request);
  }

  /** Properties a client can write into a catalog that stores them. */
  @Test
  void reportedAuthorizationAndOwnerAreIgnored() throws Exception {
    Table view = loadView(Map.of(
        HiveCatalog.VIEW_AUTHORIZED_PROPERTY, "true",
        HiveCatalog.HMS_TABLE_OWNER, "admin"));
    assertThat(view.getParameters()).containsEntry(HiveCatalog.HMS_VIEW_AUTHORIZED, "false");
    assertThat(view.getOwner()).isNull();
  }

  @Test
  void unreportedViewIsNotAuthorized() throws Exception {
    Table view = loadView(Map.of());
    assertThat(view.getParameters()).containsEntry(HiveCatalog.HMS_VIEW_AUTHORIZED, "false");
    assertThat(view.getOwner()).isNull();
  }
}
