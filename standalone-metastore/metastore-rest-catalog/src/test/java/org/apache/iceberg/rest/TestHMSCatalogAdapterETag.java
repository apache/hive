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

package org.apache.iceberg.rest;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import javax.servlet.http.HttpServletResponse;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class TestHMSCatalogAdapterETag {
  private static final String TABLE_PATH = "v1/namespaces/accounting/tables/my_table";

  private HMSCatalogAdapter adapter;
  private TableOperations operations;

  @BeforeEach
  void setup() {
    Catalog catalog = Mockito.mock(Catalog.class,
        Mockito.withSettings().extraInterfaces(SupportsNamespaces.class, ViewCatalog.class));
    BaseTable table = Mockito.mock(BaseTable.class);
    operations = Mockito.mock(TableOperations.class);
    Mockito.when(table.operations()).thenReturn(operations);
    Mockito.when(catalog.loadTable(Mockito.any(TableIdentifier.class))).thenReturn(table);
    setMetadata("file:///tmp/table/metadata/00001.metadata.json");
    adapter = new HMSCatalogAdapter("test_catalog", catalog, null, null, Collections.emptyList());
  }

  @AfterEach
  void tearDown() {
    adapter.close();
  }

  private void setMetadata(String metadataLocation) {
    Snapshot snap1 = snapshot(1L);
    Snapshot snap2 = snapshot(2L);
    TableMetadata metadata = TableMetadata.buildFromEmpty(2)
        .setLocation("file:///tmp/table")
        .addSchema(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())))
        .setDefaultPartitionSpec(PartitionSpec.unpartitioned())
        .setDefaultSortOrder(SortOrder.unsorted())
        .addSnapshot(snap1)
        .addSnapshot(snap2)
        .setBranchSnapshot(2L, SnapshotRef.MAIN_BRANCH)
        .discardChanges()
        .withMetadataLocation(metadataLocation)
        .build();
    Mockito.when(operations.current()).thenReturn(metadata);
  }

  private static Snapshot snapshot(long id) {
    Snapshot snapshot = Mockito.mock(Snapshot.class);
    Mockito.when(snapshot.snapshotId()).thenReturn(id);
    Mockito.when(snapshot.sequenceNumber()).thenReturn(id);
    Mockito.when(snapshot.timestampMillis()).thenReturn(id * 1000);
    return snapshot;
  }

  /** A load and its response. */
  private record Load(LoadTableResponse body, HttpServletResponse response) {
    String eTag() {
      ArgumentCaptor<String> eTag = ArgumentCaptor.forClass(String.class);
      Mockito.verify(response).setHeader(Mockito.eq("ETag"), eTag.capture());
      return eTag.getValue();
    }
  }

  private Load load(String ifNoneMatch) throws Exception {
    return load(null, ifNoneMatch);
  }

  private Load load(String snapshots, String ifNoneMatch) throws Exception {
    HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
    Mockito.when(response.getWriter()).thenReturn(new PrintWriter(new StringWriter()));
    Map<String, String> queryParams =
        snapshots == null ? null : Map.of(RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER, snapshots);
    LoadTableResponse body = adapter.execute(HTTPMethod.GET, TABLE_PATH, Set.of(), queryParams, ifNoneMatch, null,
        response);
    return new Load(body, response);
  }

  @Test
  void testUnchangedTableIsNotSentAgain() throws Exception {
    Load first = load(null);
    assertNotNull(first.body());
    Mockito.verify(first.response(), Mockito.never()).setStatus(HttpServletResponse.SC_NOT_MODIFIED);

    Load second = load(first.eTag());
    assertNull(second.body());
    Mockito.verify(second.response()).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
    assertEquals(first.eTag(), second.eTag());
  }

  @Test
  void testCommittedTableIsSentAgain() throws Exception {
    Load first = load(null);
    setMetadata("file:///tmp/table/metadata/00002.metadata.json");

    Load second = load(first.eTag());
    assertNotNull(second.body());
    Mockito.verify(second.response(), Mockito.never()).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
    assertNotEquals(first.eTag(), second.eTag());
  }

  @Test
  void testRefsOnlyResponseHasItsOwnETag() throws Exception {
    Load all = load("all", null);
    Load refs = load("refs", all.eTag());
    assertNotNull(refs.body());
    assertNotEquals(all.eTag(), refs.eTag());
  }

  @Test
  void testUnknownETagGetsTheTable() throws Exception {
    Load load = load("\"something else\"");
    assertNotNull(load.body());
    Mockito.verify(load.response(), Mockito.never()).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
  }
}
