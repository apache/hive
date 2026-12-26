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

package org.apache.iceberg.hive;

import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.DefaultMetaStoreFilterHookImpl;
import org.apache.hadoop.hive.metastore.ServletSecurity.AuthType;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.extension.HiveRESTCatalogServerExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that the tables {@link MetadataLocator} fetches through its narrow projection still carry
 * what server-side filter hooks need: the catalog, the names and the ownership of the table.
 */
class TestMetadataLocatorFilterHook {

  /**
   * A filter hook that, like ownership-based authorization, only lets through tables whose catalog,
   * names and owner are known.
   */
  public static class IdentityRequiredFilterHook extends DefaultMetaStoreFilterHookImpl {
    public IdentityRequiredFilterHook(Configuration conf) {
      super(conf);
    }

    @Override
    public List<Table> filterTables(List<Table> tables) throws MetaException {
      List<Table> kept = new ArrayList<>();
      for (Table table : tables) {
        if (table.isSetCatName() && table.isSetDbName() && table.isSetTableName()
            && table.isSetOwner() && table.isSetOwnerType()) {
          kept.add(table);
        }
      }
      return kept;
    }
  }

  @RegisterExtension
  private static final HiveRESTCatalogServerExtension SERVER =
      HiveRESTCatalogServerExtension.builder(AuthType.NONE)
          .configure(MetastoreConf.ConfVars.METASTORE_SERVER_FILTER_ENABLED.getVarname(), "true")
          .configure(MetastoreConf.ConfVars.FILTER_HOOK.getVarname(), IdentityRequiredFilterHook.class.getName())
          .build();

  @Test
  void testNarrowProjectionKeepsTableIdentityForFilterHooks() {
    HiveCatalog catalog = SERVER.newServerCatalog();
    Namespace namespace = Namespace.of("filter_hook_ns");
    TableIdentifier tableId = TableIdentifier.of(namespace, "filter_hook_table");
    catalog.createNamespace(namespace);
    try {
      org.apache.iceberg.Table table = catalog.createTable(tableId, new Schema());
      MetadataLocator locator = new MetadataLocator(catalog);

      // Without its catalog and ownership, the projected table would be filtered out and reported
      // as not found.
      assertThat(locator.getLocation(tableId))
          .isEqualTo(((HasTableOperations) table).operations().current().metadataFileLocation());
      assertThat(locator.isNarrowProjection()).isTrue();
    } finally {
      catalog.dropTable(tableId, false);
      catalog.dropNamespace(namespace);
    }
  }
}
