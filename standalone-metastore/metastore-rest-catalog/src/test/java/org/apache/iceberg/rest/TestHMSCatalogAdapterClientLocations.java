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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import javax.servlet.http.HttpServletResponse;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.credential.StorageAccessRequest;
import org.apache.hadoop.hive.metastore.credential.StorageOperation;
import org.apache.hadoop.hive.metastore.credential.VendedCredentialProvider;
import org.apache.hadoop.hive.metastore.credential.VendedStorageCredential;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.requests.CommitTransactionRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Tables served under client-facing locations by a {@link ClientLocationTranslator}.
 */
class TestHMSCatalogAdapterClientLocations {
  private static final String TABLE_PATH = "v1/namespaces/db/tables/tbl";
  private static final String TABLES_PATH = "v1/namespaces/db/tables";
  private static final TableIdentifier IDENT = TableIdentifier.of("db", "tbl");
  private static final String STORED_ROOT = "stored://volume/bucket";
  private static final String CLIENT_ROOT = "client://bucket";
  private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

  /**
   * Serves the tables stored under {@link #STORED_ROOT} under {@link #CLIENT_ROOT}.
   */
  private static final class TranslatingProvider implements VendedCredentialProvider, ClientLocationTranslator {
    private final List<StorageAccessRequest> vended = new ArrayList<>();
    private final List<TableMetadata> translated = new ArrayList<>();
    private UnaryOperator<TableMetadata> translation = TranslatingProvider::toClient;

    private static String toClient(String location) {
      return location.startsWith(STORED_ROOT) ? CLIENT_ROOT + location.substring(STORED_ROOT.length()) : location;
    }

    private static TableMetadata toClient(TableMetadata stored) {
      return TableMetadata.buildFrom(stored)
          .setLocation(toClient(stored.location()))
          .discardChanges()
          .withMetadataLocation(toClient(stored.metadataFileLocation()))
          .build();
    }

    @Override
    public boolean supports(StorageAccessRequest request) {
      return request.location().toString().startsWith(STORED_ROOT);
    }

    @Override
    public List<VendedStorageCredential> vend(String username, List<StorageAccessRequest> accessRequests) {
      vended.addAll(accessRequests);
      return accessRequests.stream()
          .map(request -> new VendedStorageCredential(request.location(), Map.of("token", "t"), Instant.MAX))
          .toList();
    }

    @Override
    public TableMetadata translate(TableIdentifier identifier, TableMetadata stored, FileIO io) {
      translated.add(stored);
      return translation.apply(stored);
    }

    @Override
    public Path toClientLocation(Path storedLocation) {
      return new Path(toClient(storedLocation.toString()));
    }
  }

  private Catalog catalog;
  private TableOperations operations;
  private TranslatingProvider provider;
  private HMSCatalogAdapter adapter;
  private HttpServletResponse response;
  private StringWriter output;

  private static TableMetadata metadata(String location) {
    Snapshot first = snapshot(1L);
    Snapshot second = snapshot(2L);
    return TableMetadata.buildFromEmpty(2)
        .setLocation(location)
        .addSchema(SCHEMA)
        .setDefaultPartitionSpec(PartitionSpec.unpartitioned())
        .setDefaultSortOrder(SortOrder.unsorted())
        .addSnapshot(first)
        .addSnapshot(second)
        .setBranchSnapshot(2L, SnapshotRef.MAIN_BRANCH)
        .discardChanges()
        .withMetadataLocation(location + "/metadata/v1.metadata.json")
        .build();
  }

  private static Snapshot snapshot(long id) {
    Snapshot snapshot = Mockito.mock(Snapshot.class);
    Mockito.when(snapshot.snapshotId()).thenReturn(id);
    Mockito.when(snapshot.sequenceNumber()).thenReturn(id);
    Mockito.when(snapshot.timestampMillis()).thenReturn(1000L * id);
    return snapshot;
  }

  @BeforeEach
  void setup() throws Exception {
    catalog = Mockito.mock(Catalog.class,
        Mockito.withSettings().extraInterfaces(SupportsNamespaces.class, ViewCatalog.class));
    operations = Mockito.mock(TableOperations.class);
    provider = new TranslatingProvider();
    IcebergAuthorizer authorizer = Mockito.mock(IcebergAuthorizer.class);
    Mockito.when(authorizer.resolveAllowedStorageOperations(Mockito.any(), Mockito.any(), Mockito.any()))
        .thenReturn(EnumSet.allOf(StorageOperation.class));
    adapter = new HMSCatalogAdapter("test_catalog", catalog, authorizer,
        new IcebergVendedCredentialProvider(authorizer, provider), Collections.emptyList());
    response = Mockito.mock(HttpServletResponse.class);
    output = new StringWriter();
    Mockito.when(response.getWriter()).thenReturn(new PrintWriter(output));
  }

  @AfterEach
  void tearDown() throws Exception {
    adapter.close();
  }

  private void storeTable(String location) {
    TableMetadata stored = metadata(location);
    BaseTable table = Mockito.mock(BaseTable.class);
    Mockito.when(table.operations()).thenReturn(operations);
    Mockito.when(table.location()).thenReturn(location);
    Mockito.when(table.io()).thenReturn(Mockito.mock(FileIO.class));
    Mockito.when(operations.current()).thenReturn(stored);
    Mockito.when(catalog.loadTable(IDENT)).thenReturn(table);
  }

  private LoadTableResponse loadTable(Set<AccessDelegationMode> modes, Map<String, String> query)
      throws Exception {
    return adapter.execute(HTTPMethod.GET, TABLE_PATH, modes, query, null, response);
  }

  @Test
  void loadReturnsTranslatedMetadataWithoutCredentials() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");

    LoadTableResponse loaded = loadTable(Set.of(), null);

    Assertions.assertEquals(CLIENT_ROOT + "/db/tbl", loaded.tableMetadata().location());
    Assertions.assertEquals(CLIENT_ROOT + "/db/tbl/metadata/v1.metadata.json", loaded.metadataLocation());
    Assertions.assertTrue(loaded.credentials().isEmpty());
    Assertions.assertTrue(provider.vended.isEmpty());
  }

  @Test
  void onlyTheRequestedSnapshotsAreTranslated() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");

    LoadTableResponse loaded = loadTable(Set.of(),
        ImmutableMap.of(RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER, "refs"));

    Assertions.assertEquals(1, provider.translated.size());
    Assertions.assertEquals(1, provider.translated.get(0).snapshots().size());
    Assertions.assertEquals(List.of(2L),
        loaded.tableMetadata().snapshots().stream().map(Snapshot::snapshotId).toList());
    Assertions.assertEquals(CLIENT_ROOT + "/db/tbl/metadata/v1.metadata.json", loaded.metadataLocation());
  }

  @Test
  void registeredTableIsTranslated() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");
    Table table = catalog.loadTable(IDENT);
    Mockito.when(catalog.registerTable(IDENT, STORED_ROOT + "/db/tbl/metadata/v1.metadata.json", false))
        .thenReturn(table);
    RegisterTableRequest register = ImmutableRegisterTableRequest.builder()
        .name("tbl")
        .metadataLocation(STORED_ROOT + "/db/tbl/metadata/v1.metadata.json")
        .build();

    LoadTableResponse loaded = adapter.execute(HTTPMethod.POST, "v1/namespaces/db/register", Set.of(), null,
        register, response);

    Assertions.assertEquals(CLIENT_ROOT + "/db/tbl", loaded.tableMetadata().location());
  }

  @Test
  void credentialsAreReadOnlyWithClientPrefixes() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");

    LoadTableResponse loaded = loadTable(Set.of(AccessDelegationMode.VENDED_CREDENTIALS), null);

    Assertions.assertEquals(List.of(new StorageAccessRequest(new Path(STORED_ROOT + "/db/tbl"),
        EnumSet.of(StorageOperation.LIST, StorageOperation.READ))), provider.vended);
    Assertions.assertEquals(List.of(CLIENT_ROOT + "/db/tbl"),
        loaded.credentials().stream().map(Credential::prefix).toList());
  }

  @Test
  void untranslatedTableIsServedAsStored() throws Exception {
    storeTable("plain://bucket/db/tbl");

    LoadTableResponse loaded = loadTable(Set.of(AccessDelegationMode.VENDED_CREDENTIALS), null);

    Assertions.assertEquals("plain://bucket/db/tbl", loaded.tableMetadata().location());
    Assertions.assertTrue(provider.translated.isEmpty());
    Assertions.assertEquals(List.of(new StorageAccessRequest(new Path("plain://bucket/db/tbl"),
        EnumSet.allOf(StorageOperation.class))), provider.vended);
    Assertions.assertEquals(List.of("plain://bucket/db/tbl"),
        loaded.credentials().stream().map(Credential::prefix).toList());
  }

  @Test
  void failedTranslationFailsTheRequest() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");
    provider.translation = stored -> {
      throw new IllegalStateException("cannot translate " + stored.metadataFileLocation());
    };

    Assertions.assertNull(loadTable(Set.of(AccessDelegationMode.VENDED_CREDENTIALS), null));
    Mockito.verify(response).setStatus(500);
    Assertions.assertFalse(output.toString().contains(STORED_ROOT));
    Assertions.assertTrue(provider.vended.isEmpty());
  }

  @Test
  void translationMustKeepTheTableUuid() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");
    provider.translation = stored -> metadata(CLIENT_ROOT + "/db/tbl");

    Assertions.assertNull(loadTable(Set.of(), null));
    Mockito.verify(response).setStatus(500);
  }

  @Test
  void translationMustBeUnderTheClientLocation() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");
    provider.translation = stored -> TableMetadata.buildFrom(stored)
        .setLocation("other://bucket/db/tbl")
        .discardChanges()
        .withMetadataLocation("other://bucket/db/tbl/metadata/v1.metadata.json")
        .build();

    Assertions.assertNull(loadTable(Set.of(), null));
    Mockito.verify(response).setStatus(500);
  }

  @Test
  void translatedMetadataFileMustBeInClientForm() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");
    provider.translation = stored -> TableMetadata.buildFrom(stored)
        .setLocation(CLIENT_ROOT + "/db/tbl")
        .discardChanges()
        .withMetadataLocation(stored.metadataFileLocation())
        .build();

    Assertions.assertNull(loadTable(Set.of(), null));
    Mockito.verify(response).setStatus(500);
  }

  @Test
  void updateOfTranslatedTableIsRejected() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");
    UpdateTableRequest update = UpdateTableRequest.create(IDENT, List.of(), List.of());

    Assertions.assertNull(adapter.execute(HTTPMethod.POST, TABLE_PATH, Set.of(), null, update, response));
    Mockito.verify(response).setStatus(406);
    Mockito.verify(operations, Mockito.never()).commit(Mockito.any(), Mockito.any());
  }

  @Test
  void transactionOnTranslatedTableIsRejected() throws Exception {
    storeTable(STORED_ROOT + "/db/tbl");
    CommitTransactionRequest transaction = new CommitTransactionRequest(
        List.of(UpdateTableRequest.create(IDENT, List.of(), List.of())));

    Assertions.assertNull(
        adapter.execute(HTTPMethod.POST, "v1/transactions/commit", Set.of(), null, transaction, response));
    Mockito.verify(response).setStatus(406);
    Mockito.verify(operations, Mockito.never()).commit(Mockito.any(), Mockito.any());
  }

  @Test
  void stagedCreateUnderTranslatedLocationIsRejected() throws Exception {
    CreateTableRequest create = CreateTableRequest.builder()
        .withName("tbl")
        .withSchema(SCHEMA)
        .withLocation(STORED_ROOT + "/db/tbl")
        .stageCreate()
        .build();

    Assertions.assertNull(adapter.execute(HTTPMethod.POST, TABLES_PATH,
        Set.of(AccessDelegationMode.VENDED_CREDENTIALS), null, create, response));
    Mockito.verify(response).setStatus(406);
    Assertions.assertTrue(provider.vended.isEmpty());
    Mockito.verify((SupportsNamespaces) catalog).loadNamespaceMetadata(Namespace.of("db"));
  }
}
