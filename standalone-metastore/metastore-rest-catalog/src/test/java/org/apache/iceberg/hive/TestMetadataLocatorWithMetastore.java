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

import org.apache.hadoop.hive.metastore.ServletSecurity.AuthType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.extension.HiveRESTCatalogServerExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that {@link MetadataLocator} resolves metadata locations through the single parameter
 * projection against a real metastore, without falling back to fetching whole tables.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestMetadataLocatorWithMetastore {
  private static final Namespace NAMESPACE = Namespace.of("locator_test_ns");
  private static final TableIdentifier TABLE_ID = TableIdentifier.of(NAMESPACE, "locator_test_table");

  @RegisterExtension
  private static final HiveRESTCatalogServerExtension SERVER =
      HiveRESTCatalogServerExtension.builder(AuthType.NONE).build();

  private HiveCatalog catalog;

  @BeforeAll
  void setupAll() {
    catalog = SERVER.newServerCatalog();
  }

  @AfterEach
  void cleanup() {
    try {
      catalog.dropTable(TABLE_ID, false);
    } catch (Exception ignored) {
      // the table may not exist
    }
    try {
      catalog.dropNamespace(NAMESPACE);
    } catch (Exception ignored) {
      // the namespace may not exist
    }
  }

  private static String metadataLocation(Table table) {
    return ((HasTableOperations) table).operations().current().metadataFileLocation();
  }

  @Test
  void testLocationThroughNarrowProjection() {
    catalog.createNamespace(NAMESPACE);
    Table table = catalog.createTable(TABLE_ID, new Schema());
    MetadataLocator locator = new MetadataLocator(catalog);

    assertThat(locator.getLocation(TABLE_ID)).isEqualTo(metadataLocation(table));
    assertThat(locator.getLocation(TableIdentifier.of("locator_test_ns", "locator_test_table", "snapshots")))
        .isEqualTo(metadataLocation(table));

    DataFile file = DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(table.location() + "/data/file-0.parquet")
        .withFileSizeInBytes(1024).withRecordCount(1).build();
    table.newAppend().appendFile(file).commit();
    assertThat(locator.getLocation(TABLE_ID)).isEqualTo(metadataLocation(table));

    assertThat(locator.getLocation(TableIdentifier.of(NAMESPACE, "missing"))).isNull();
    assertThat(locator.isNarrowProjection()).as("the metastore must accept the single parameter projection")
        .isTrue();
  }
}
