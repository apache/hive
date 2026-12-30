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

import java.util.Properties;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hive.IcebergCatalogProperties;
import org.apache.iceberg.mr.Catalogs;
import org.apache.iceberg.mr.InputFormatConfig;
import org.apache.iceberg.mr.hive.test.StrictGlueLikeRestCatalogExtension;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link IcebergTableUtil#getTable} loads Iceberg metadata tables locally when a catalog is
 * configured, instead of asking the catalog to resolve a nested table name (which strict Glue-like REST
 * catalogs reject).
 */
class TestIcebergTableUtilRestCatalogMetadataTable {

  private static final String CATALOG_NAME = "ice01";
  private static final String TABLE_NAME = "meta_util_src";
  private static final String REST_CATALOG_PREFIX =
      String.format("%s%s.", IcebergCatalogProperties.CATALOG_CONFIG_PREFIX, CATALOG_NAME);

  @RegisterExtension
  static final StrictGlueLikeRestCatalogExtension REST_SERVER = new StrictGlueLikeRestCatalogExtension();

  @Test
  void loadsSnapshotsMetadataTableWithoutNestedCatalogTableName() {
    TableIdentifier tableId = TableIdentifier.of("default", TABLE_NAME);
    Schema schema = new Schema(optional(1, "id", Types.IntegerType.get()));
    RESTCatalog restCatalog = new RESTCatalog();
    restCatalog.initialize(CATALOG_NAME, java.util.Map.of("uri", REST_SERVER.getRestEndpoint()));
    restCatalog.createTable(tableId, schema, PartitionSpec.unpartitioned());
    assertThatThrownBy(() -> restCatalog.loadTable(
        TableIdentifier.of(Namespace.of("default", TABLE_NAME), MetadataTableType.SNAPSHOTS.name().toLowerCase())))
        .hasMessageContaining("Invalid namespace name");

    HiveConf hiveConf = catalogClientConf();
    Properties serdeProps = new Properties();
    serdeProps.setProperty(Catalogs.NAME, tableId.toString());
    serdeProps.setProperty(InputFormatConfig.CATALOG_NAME, CATALOG_NAME);
    serdeProps.setProperty(IcebergAcidUtil.META_TABLE_PROPERTY,
        MetadataTableType.SNAPSHOTS.name().toLowerCase());

    Table metadataTable = IcebergTableUtil.getTable(hiveConf, serdeProps, true);

    assertThat(metadataTable.schema().findField("snapshot_id")).isNotNull();
    assertThat(metadataTable.name()).contains("snapshots");
  }

  private static HiveConf catalogClientConf() {
    HiveConf conf = new HiveConf();
    conf.set(ConfVars.METASTORE_CLIENT_IMPL.getVarname(),
        "org.apache.iceberg.hive.rest.catalog.client.HiveRESTCatalogClient");
    conf.set(ConfVars.CATALOG_DEFAULT.getVarname(), CATALOG_NAME);
    conf.set(REST_CATALOG_PREFIX + "uri", REST_SERVER.getRestEndpoint());
    conf.set(REST_CATALOG_PREFIX + CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST);
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE, "/warehouse");
    return conf;
  }
}
