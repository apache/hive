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

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.CatalogTests;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.rest.HTTPHeaders.HTTPHeader;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.extension.MockHiveAuthorizer;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.function.Executable;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class BaseRESTCatalogTests extends CatalogTests<RESTCatalog> {
  private RESTCatalog catalog;

  protected abstract Map<String, String> getDefaultClientConfiguration() throws Exception;

  protected abstract Optional<Map<String, String>> getPermissionTestClientConfiguration() throws Exception;

  protected abstract Optional<Map<String, String>> getPermissionReadOnlyClientConfiguration() throws Exception;

  @BeforeAll
  void setupAll() throws Exception {
    catalog = RCKUtils.initCatalogClient(getDefaultClientConfiguration());
    Assertions.assertEquals(Collections.singletonList(Namespace.of("default")), catalog.listNamespaces());
  }

  @BeforeEach
  void setup() {
    RCKUtils.purgeCatalogTestEntries(catalog);
  }

  @AfterAll
  void teardownAll() throws Exception {
    catalog.close();
  }

  @Override
  protected RESTCatalog catalog() {
    return catalog;
  }

  @Override
  protected RESTCatalog initCatalog(String catalogName, Map<String, String> additionalProperties) {
    try {
      Map<String, String> properties = new HashMap<>(getDefaultClientConfiguration());
      properties.putAll(additionalProperties);
      return RCKUtils.initCatalogClient(properties);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  protected boolean requiresNamespaceCreate() {
    return true;
  }

  @Override
  protected boolean supportsNamesWithSlashes() {
    return false;
  }

  @Override
  protected boolean supportsServerSideRetry() {
    return true;
  }

  private void testUnauthorizedAccess(Executable executable) {
    Assertions.assertThrows(ForbiddenException.class, executable);
  }

  @Test
  void testPermissionsWithDeniedUser() throws Exception {
    var properties = getPermissionTestClientConfiguration();
    if (properties.isEmpty()) {
      return;
    }
    var db = Namespace.of("permission_test_db");
    var table = TableIdentifier.of(db, "test_table");
    var view = TableIdentifier.of(db, "test_view");
    try (var client = RCKUtils.initCatalogClient(getDefaultClientConfiguration())) {
      client.createNamespace(db);
      client.createTable(table, new Schema());
      client.buildView(view).withQuery("hive", "SELECT count(*) FROM default.permission_test")
          .withSchema(new Schema()).withDefaultNamespace(db).create();
    } catch (IOException e) {
      throw new AssertionError("Catalog operation failed", e);
    }
    try (var client = RCKUtils.initCatalogClient(properties.get())) {
      // List operations are result-filtered: a user who can read nothing sees an empty listing
      // rather than an error.
      Assertions.assertFalse(client.listNamespaces().contains(db));
      testUnauthorizedAccess(() -> client.namespaceExists(db));
      testUnauthorizedAccess(() -> client.loadNamespaceMetadata(db));
      testUnauthorizedAccess(() -> client.createNamespace(Namespace.of("new-db")));
      testUnauthorizedAccess(() -> client.dropNamespace(db));
      testUnauthorizedAccess(() -> client.setProperties(db, Collections.singletonMap("key", "value")));
      testUnauthorizedAccess(() -> client.removeProperties(db, Collections.singleton("key")));

      Assertions.assertTrue(client.listTables(db).isEmpty());
      testUnauthorizedAccess(() -> client.tableExists(table));
      testUnauthorizedAccess(() -> client.loadTable(table));
      testUnauthorizedAccess(() -> client.createTable(TableIdentifier.of(db, "new-table"), new Schema()));
      testUnauthorizedAccess(() -> client.renameTable(table, TableIdentifier.of(db, "new-table")));
      testUnauthorizedAccess(() -> client.dropTable(table));

      Assertions.assertTrue(client.listViews(db).isEmpty());
      testUnauthorizedAccess(() -> client.viewExists(view));
      testUnauthorizedAccess(() -> client.loadView(view));
      testUnauthorizedAccess(() -> client.buildView(TableIdentifier.of(db, "new-view"))
          .withQuery("hive", "SELECT count(*) FROM default.permission_test").withSchema(new Schema())
          .withDefaultNamespace(db).create());
      testUnauthorizedAccess(() -> client.renameView(view, TableIdentifier.of(db, "new-view")));
      testUnauthorizedAccess(() -> client.dropView(view));

      testUnauthorizedAccess(() -> client.newCreateTableTransaction(TableIdentifier.of(db, "test"),
          new Schema()));
      testUnauthorizedAccess(() -> client.newReplaceTableTransaction(TableIdentifier.of(db, "test"),
          new Schema(), true));
      var dummyMetadata = TableMetadata.newTableMetadata(new Schema(), PartitionSpec.unpartitioned(),
          "dummy-location", Collections.emptyMap());
      testUnauthorizedAccess(() -> client.commitTransaction(TableCommit.create(table, dummyMetadata, dummyMetadata)));
    } catch (IOException e) {
      throw new AssertionError("Catalog operation failed", e);
    }
  }

  @Test
  void testPermissionsWithReadOnlyUser() throws Exception {
    var properties = getPermissionReadOnlyClientConfiguration();
    if (properties.isEmpty()) {
      return;
    }
    var db = Namespace.of("permission_read_only_db");
    var emptyDb = Namespace.of("permission_read_only_db_empty");
    var table = TableIdentifier.of(db, "test_table");
    var view = TableIdentifier.of(db, "test_view");
    try (var client = RCKUtils.initCatalogClient(getDefaultClientConfiguration())) {
      client.createNamespace(db);
      client.createNamespace(emptyDb);
      client.createTable(table, new Schema());
      client.buildView(view).withQuery("hive", "SELECT count(*) FROM default.permission_test")
          .withSchema(new Schema()).withDefaultNamespace(db).create();
    } catch (IOException e) {
      throw new AssertionError("Catalog operation failed", e);
    }
    try (var client = RCKUtils.initCatalogClient(properties.get())) {
      // A read-only user can read, so result-filtered listings still show what they may read.
      Assertions.assertTrue(client.listNamespaces().contains(db));
      Assertions.assertTrue(client.namespaceExists(db));
      Assertions.assertNotNull(client.loadNamespaceMetadata(db));
      testUnauthorizedAccess(() -> client.createNamespace(Namespace.of("new-db")));
      testUnauthorizedAccess(() -> client.dropNamespace(emptyDb));
      testUnauthorizedAccess(() -> client.setProperties(db, Collections.singletonMap("key", "value")));
      testUnauthorizedAccess(() -> client.removeProperties(db, Collections.singleton("key")));

      Assertions.assertEquals(Collections.singletonList(table), client.listTables(db));
      Assertions.assertTrue(client.tableExists(table));
      Assertions.assertNotNull(client.loadTable(table));
      testUnauthorizedAccess(() -> client.createTable(TableIdentifier.of(db, "new-table"), new Schema()));
      testUnauthorizedAccess(() -> client.renameTable(table, TableIdentifier.of(db, "new-table")));
      testUnauthorizedAccess(() -> client.dropTable(table));

      Assertions.assertEquals(Collections.singletonList(view), client.listViews(db));
      Assertions.assertTrue(client.viewExists(view));
      Assertions.assertNotNull(client.loadView(view));
      testUnauthorizedAccess(() -> client.buildView(TableIdentifier.of(db, "new-view"))
          .withQuery("hive", "SELECT count(*) FROM default.permission_test").withSchema(new Schema())
          .withDefaultNamespace(db).create());
      testUnauthorizedAccess(() -> client.renameView(view, TableIdentifier.of(db, "new-view")));
      testUnauthorizedAccess(() -> client.dropView(view));

      testUnauthorizedAccess(() -> client.newCreateTableTransaction(TableIdentifier.of(db, "test"),
          new Schema()));
      testUnauthorizedAccess(() -> client.newReplaceTableTransaction(TableIdentifier.of(db, "test"),
          new Schema(), true));

      var loadedTable = (BaseTable) client.loadTable(table);
      TableMetadata base = loadedTable.operations().current();
      TableMetadata updated = TableMetadata.buildFrom(base).setProperties(Map.of("key", "value")).build();
      testUnauthorizedAccess(() -> client.commitTransaction(TableCommit.create(table, base, updated)));
    } catch (IOException e) {
      throw new AssertionError("Catalog operation failed", e);
    }
  }

  @Test
  void testCreateTableWithDefaultLocation() {
    var tableIdentifier = TableIdentifier.of("default", "create-table-default");
    Table table = catalog.buildTable(tableIdentifier, new Schema()).create();
    Assertions.assertTrue(table.location().contains("/external/create-table-default-"));
    Assertions.assertEquals(table.location(), catalog.loadTable(tableIdentifier).location());
  }

  @Test
  void testCreateTableWithAllowedLocation() {
    var tableIdentifier = TableIdentifier.of("default", "create-table-allowed");
    var location = MockHiveAuthorizer.ALLOWED_PREFIX + "/create-table-allowed";
    Table table = catalog.buildTable(tableIdentifier, new Schema()).withLocation(location).create();
    Assertions.assertEquals(location, table.location());
    Assertions.assertEquals(table.location(), catalog.loadTable(tableIdentifier).location());
  }

  @Test
  void testCreateTableWithDeniedLocation() {
    var tableIdentifier = TableIdentifier.of("default", "create-table-denied");
    var location = MockHiveAuthorizer.DENIED_PREFIX + "/create-table-denied";
    Catalog.TableBuilder builder = catalog.buildTable(tableIdentifier, new Schema()).withLocation(location);
    Assertions.assertThrows(ForbiddenException.class, builder::create);
    Assertions.assertThrows(NoSuchTableException.class, () -> catalog.loadTable(tableIdentifier));
  }

  @Test
  void testStageCreateTableWithDefaultLocation() {
    var tableIdentifier = TableIdentifier.of("default", "stage-create-table-default");
    Transaction transaction = catalog.buildTable(tableIdentifier, new Schema()).createTransaction();
    Assertions.assertTrue(transaction.table().location().contains("/external/stage-create-table-default-"));
    Assertions.assertThrows(NoSuchTableException.class, () -> catalog.loadTable(tableIdentifier));
  }

  @Test
  void testStageCreateTableWithAllowedLocation() {
    var tableIdentifier = TableIdentifier.of("default", "stage-create-table-allowed");
    var location = MockHiveAuthorizer.ALLOWED_PREFIX + "/stage-create-table-allowed";
    Transaction transaction = catalog.buildTable(tableIdentifier, new Schema()).withLocation(location)
        .createTransaction();
    Assertions.assertEquals(location, transaction.table().location());
    Assertions.assertThrows(NoSuchTableException.class, () -> catalog.loadTable(tableIdentifier));
  }

  @Test
  void testStageCreateTableWithDeniedLocation() {
    var tableIdentifier = TableIdentifier.of("default", "stage-create-table-denied");
    var location = MockHiveAuthorizer.DENIED_PREFIX + "/stage-create-table-denied";
    Catalog.TableBuilder builder = catalog.buildTable(tableIdentifier, new Schema()).withLocation(location);
    Assertions.assertThrows(ForbiddenException.class, builder::createTransaction);
    Assertions.assertThrows(NoSuchTableException.class, () -> catalog.loadTable(tableIdentifier));
  }

  private static String writeMetadataFile(String directory, String tableLocation) throws IOException {
    var metadataLocation = directory + "/v1.metadata.json";
    Files.deleteIfExists(java.nio.file.Path.of(metadataLocation));
    var io = new HadoopFileIO(new Configuration(false));
    var metadata = TableMetadata.newTableMetadata(new Schema(), PartitionSpec.unpartitioned(), tableLocation,
        Collections.emptyMap());
    TableMetadataParser.write(metadata, io.newOutputFile(metadataLocation));
    return metadataLocation;
  }

  @Test
  void testRegisterTableWithDeniedLocation() {
    var tableIdentifier = TableIdentifier.of("default", "register-table-denied");
    var metadataLocation = MockHiveAuthorizer.DENIED_PREFIX + "/register-table-denied/v1.metadata.json";
    Assertions.assertThrows(ForbiddenException.class, () -> catalog.registerTable(tableIdentifier, metadataLocation));
    Assertions.assertThrows(NoSuchTableException.class, () -> catalog.loadTable(tableIdentifier));
  }

  @Test
  void testRegisterTableWithDeniedEmbeddedLocation() throws IOException {
    var tableIdentifier = TableIdentifier.of("default", "register-table-embedded-denied");
    var tableLocation = MockHiveAuthorizer.DENIED_PREFIX + "/register-table-embedded-denied";
    var metadataLocation = writeMetadataFile(
        MockHiveAuthorizer.ALLOWED_PREFIX + "/register-table-embedded-denied", tableLocation);
    Assertions.assertThrows(ForbiddenException.class, () -> catalog.registerTable(tableIdentifier, metadataLocation));
    Assertions.assertThrows(NoSuchTableException.class, () -> catalog.loadTable(tableIdentifier));
  }

  @Test
  void testDropTablePurgeDoesNotDeleteFilesOutsideTableLocation() throws IOException {
    var victimDirectory = java.nio.file.Path.of(MockHiveAuthorizer.ALLOWED_PREFIX, "structural-fence-victim");
    Files.createDirectories(victimDirectory);
    var victimFile = victimDirectory.resolve("victim-data.txt");
    Files.writeString(victimFile, "victim data");

    var tableIdentifier = TableIdentifier.of("default", "structural-fence-attacker");
    var tableLocation = MockHiveAuthorizer.ALLOWED_PREFIX + "/structural-fence-attacker";
    Table table = catalog.buildTable(tableIdentifier, new Schema()).withLocation(tableLocation).create();

    var ownedDirectory = java.nio.file.Path.of(MockHiveAuthorizer.ALLOWED_PREFIX, "structural-fence-attacker", "data");
    Files.createDirectories(ownedDirectory);
    var ownedFile = ownedDirectory.resolve("owned-data.txt");
    Files.writeString(ownedFile, "owned data");

    DataFile victimDataFile = DataFiles.builder(table.spec())
        .withPath(victimFile.toUri().toString())
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(Files.size(victimFile))
        .withRecordCount(1)
        .build();
    DataFile ownedDataFile = DataFiles.builder(table.spec())
        .withPath(ownedFile.toUri().toString())
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(Files.size(ownedFile))
        .withRecordCount(1)
        .build();
    table.newAppend().appendFile(victimDataFile).appendFile(ownedDataFile).commit();

    Assertions.assertTrue(catalog.dropTable(tableIdentifier, true));
    Assertions.assertThrows(NoSuchTableException.class, () -> catalog.loadTable(tableIdentifier));
    Assertions.assertTrue(Files.exists(victimFile), "purge must not delete files outside the table location");
    Assertions.assertFalse(Files.exists(ownedFile), "purge must delete files nested inside the table location");
  }

  // Caches ETag for 304 hits through Jetty and invalidates it after a schema commit.
  @Test
  void testLoadTableCachesETagAndInvalidatesOnCommit() throws Exception {
    TableIdentifier ident = TableIdentifier.of("default", "freshness_test");
    List<TableLoadTrace> traces = new ArrayList<>();
    try (RESTCatalog tracedCatalog = openTracedCatalog(Map.of(), traces)) {
      Table created = tracedCatalog.createTable(ident, SINGLE_INT_COLUMN_SCHEMA);
      Assertions.assertNotNull(created);
      Assertions.assertTrue(tracedCatalog.tableExists(ident));

      // First load populates tableCache with the ETag from 200 OK
      Table firstLoad = tracedCatalog.loadTable(ident);
      Assertions.assertEquals(1, traces.size());
      TableLoadTrace firstCall = traces.getFirst();
      Assertions.assertNull(firstCall.ifNoneMatch());
      Assertions.assertNotNull(firstCall.responseETag());
      Assertions.assertFalse(firstCall.notModified());

      // Second load sends If-None-Match and receives 304 Not Modified
      Table secondLoad = tracedCatalog.loadTable(ident);
      Assertions.assertEquals(2, traces.size());
      TableLoadTrace secondCall = traces.get(1);
      Assertions.assertEquals(firstCall.responseETag(), secondCall.ifNoneMatch());
      Assertions.assertEquals(firstCall.responseETag(), secondCall.responseETag());
      Assertions.assertTrue(secondCall.notModified());
      Assertions.assertEquals(1, secondLoad.schema().columns().size());

      // Update table schema to trigger a new metadata commit and invalidate the ETag
      firstLoad.updateSchema().addColumn("name", StringType.get()).commit();

      // Load after commit receives 200 OK with the updated schema and a new ETag
      Table refreshed = tracedCatalog.loadTable(ident);
      Assertions.assertEquals(3, traces.size());
      TableLoadTrace postCommitCall = traces.get(2);
      Assertions.assertFalse(postCommitCall.notModified());
      Assertions.assertNotNull(postCommitCall.responseETag());
      Assertions.assertNotEquals(firstCall.responseETag(), postCommitCall.responseETag());
      Assertions.assertEquals(2, refreshed.schema().columns().size());
      Assertions.assertNotNull(refreshed.schema().findField("name"));

      // Subsequent load sends the updated ETag and receives 304 Not Modified
      Table cachedAgain = tracedCatalog.loadTable(ident);
      Assertions.assertEquals(4, traces.size());
      TableLoadTrace finalCall = traces.get(3);
      Assertions.assertEquals(postCommitCall.responseETag(), finalCall.ifNoneMatch());
      Assertions.assertEquals(postCommitCall.responseETag(), finalCall.responseETag());
      Assertions.assertTrue(finalCall.notModified());
      Assertions.assertEquals(2, cachedAgain.schema().columns().size());
    }
  }

  // Gives snapshot-loading-mode=refs its own ETag and verifies repeat loads return 304.
  @Test
  void testLoadTableSnapshotModeRefsUsesDistinctETag() throws Exception {
    TableIdentifier ident = TableIdentifier.of("default", "freshness_refs_test");
    catalog.createTable(ident, SINGLE_INT_COLUMN_SCHEMA);

    List<TableLoadTrace> allTraces = new ArrayList<>();
    try (RESTCatalog allCatalog = openTracedCatalog(Map.of(), allTraces)) {
      allCatalog.loadTable(ident);
    }

    List<TableLoadTrace> refsTraces = new ArrayList<>();
    Map<String, String> refsProps =
        Map.of(
            RESTCatalogProperties.SNAPSHOT_LOADING_MODE,
            RESTCatalogProperties.SnapshotMode.REFS.name());
    try (RESTCatalog refsCatalog = openTracedCatalog(refsProps, refsTraces)) {
      refsCatalog.loadTable(ident);
      refsCatalog.loadTable(ident);
    }

    Assertions.assertEquals(1, allTraces.size());
    Assertions.assertEquals(2, refsTraces.size());
    Assertions.assertNotNull(allTraces.getFirst().responseETag());
    Assertions.assertNotNull(refsTraces.get(0).responseETag());
    Assertions.assertNotEquals(allTraces.getFirst().responseETag(), refsTraces.get(0).responseETag());
    Assertions.assertEquals(refsTraces.get(0).responseETag(), refsTraces.get(1).responseETag());
    Assertions.assertTrue(refsTraces.get(1).notModified());
  }

  // Returns 400 when If-None-Match is * on an existing table, and 404 once dropped.
  @Test
  void testWildcardIfNoneMatchReturns400WhenExistsAnd404WhenMissing() throws IOException {
    TableIdentifier ident = TableIdentifier.of("default", "freshness_wildcard_test");
    catalog.createTable(ident, SINGLE_INT_COLUMN_SCHEMA);

    try (RESTCatalog wildcardClient =
        initCatalog("hms-rest", Map.of("header." + TableETags.IF_NONE_MATCH, "*"))) {
      Assertions.assertThrows(BadRequestException.class, () -> wildcardClient.loadTable(ident));
      catalog.dropTable(ident);
      // Missing table must still yield 404 rather than 400 when If-None-Match is '*'
      Assertions.assertThrows(NoSuchTableException.class, () -> wildcardClient.loadTable(ident));
    }
  }

  // Rejects unauthorized users with 403 before evaluating matching ETags or wildcard *.
  @Test
  void testLoadTableAuthorizesBeforeETagCheck() throws Exception {
    Optional<Map<String, String>> deniedConfig = getPermissionTestClientConfiguration();
    if (deniedConfig.isEmpty()) {
      return;
    }

    Namespace db = Namespace.of("etag_permission_test_db");
    TableIdentifier table = TableIdentifier.of(db, "test_table");
    try {
      catalog.createNamespace(db);
      catalog.createTable(table, SINGLE_INT_COLUMN_SCHEMA);
      List<TableLoadTrace> traces = new ArrayList<>();
      try (RESTCatalog authorizedClient = openTracedCatalog(Map.of(), traces)) {
        authorizedClient.loadTable(table);
      }
      Assertions.assertEquals(1, traces.size());
      String currentETag = traces.getFirst().responseETag();
      Assertions.assertNotNull(currentETag);

      for (String ifNoneMatch : List.of(currentETag, "*")) {
        Map<String, String> deniedProps = new HashMap<>(deniedConfig.get());
        deniedProps.put("header." + TableETags.IF_NONE_MATCH, ifNoneMatch);
        try (RESTCatalog deniedClient = RCKUtils.initCatalogClient(deniedProps)) {
          Assertions.assertThrows(ForbiddenException.class, () -> deniedClient.loadTable(table));
        }
      }
    } finally {
      if (catalog.tableExists(table)) {
        catalog.dropTable(table);
      }
      if (catalog.namespaceExists(db)) {
        catalog.dropNamespace(db);
      }
    }
  }

  private static final Schema SINGLE_INT_COLUMN_SCHEMA =
      new Schema(NestedField.required(1, "id", IntegerType.get()));

  // Captures sent If-None-Match, returned ETag, and whether the server replied 304 Not Modified.
  private record TableLoadTrace(String ifNoneMatch, String responseETag, boolean notModified) {}

  // Opens an isolated RESTCatalog wrapping HTTPClient with TracingHTTPClient to log load calls.
  private RESTCatalog openTracedCatalog(
      Map<String, String> additionalProperties, List<TableLoadTrace> traces) throws Exception {
    Map<String, String> props = new HashMap<>(getDefaultClientConfiguration());
    props.putAll(additionalProperties);
    RESTCatalog tracedCatalog =
        new RESTCatalog(
            SessionCatalog.SessionContext.createEmpty(),
            cfg ->
                new TracingHTTPClient(
                    HTTPClient.builder(cfg)
                        .uri(cfg.get(CatalogProperties.URI))
                        .withHeaders(RESTUtil.configHeaders(cfg))
                        .build(),
                    traces));
    tracedCatalog.initialize("hms-rest", props);
    return tracedCatalog;
  }

  // RESTCatalog.loadTable hides HTTP headers and 304 status codes, so this wraps HTTPClient to
  // record each load's wire If-None-Match header, response ETag, and 304 status for assertions.
  private static final class TracingHTTPClient extends BaseHTTPClient {
    private final HTTPClient delegate;
    private final List<TableLoadTrace> traces;

    private TracingHTTPClient(HTTPClient delegate, List<TableLoadTrace> traces) {
      this.delegate = delegate;
      this.traces = traces;
    }

    @Override
    public RESTClient withAuthSession(AuthSession session) {
      return new TracingHTTPClient(delegate.withAuthSession(session), traces);
    }

    @Override
    protected HTTPRequest buildRequest(
        HTTPMethod method,
        String path,
        Map<String, String> queryParams,
        Map<String, String> headers,
        Object body) {
      return delegate.buildRequest(method, path, queryParams, headers, body);
    }

    @Override
    protected <T extends RESTResponse> T execute(
        HTTPRequest req,
        Class<T> responseType,
        Consumer<ErrorResponse> errorHandler,
        Consumer<Map<String, String>> responseHeaders) {
      return traceTableLoad(
          req,
          responseType,
          responseHeaders,
          c -> delegate.execute(req, responseType, errorHandler, c));
    }

    @Override
    protected <T extends RESTResponse> T execute(
        HTTPRequest req,
        Class<T> responseType,
        Consumer<ErrorResponse> errorHandler,
        Consumer<Map<String, String>> responseHeaders,
        ParserContext parserContext) {
      return traceTableLoad(
          req,
          responseType,
          responseHeaders,
          c -> delegate.execute(req, responseType, errorHandler, c, parserContext));
    }

    private <T extends RESTResponse> T traceTableLoad(
        HTTPRequest req,
        Class<T> responseType,
        Consumer<Map<String, String>> responseHeaders,
        Function<Consumer<Map<String, String>>, T> call) {
      if (req.method() != HTTPMethod.GET || responseType != LoadTableResponse.class) {
        return call.apply(responseHeaders);
      }
      Map<String, String> captured = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      T result =
          call.apply(
              headers -> {
                captured.putAll(headers);
                if (responseHeaders != null) {
                  responseHeaders.accept(headers);
                }
              });
      String ifNoneMatch =
          req.headers().firstEntry(TableETags.IF_NONE_MATCH).map(HTTPHeader::value).orElse(null);
      traces.add(new TableLoadTrace(ifNoneMatch, captured.get(TableETags.ETAG), result == null));
      return result;
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }
}
