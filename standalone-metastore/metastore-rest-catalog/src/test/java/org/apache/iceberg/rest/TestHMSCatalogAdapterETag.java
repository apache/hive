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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.servlet.http.HttpServletRequest;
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
import org.apache.iceberg.catalog.Catalog.TableBuilder;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class TestHMSCatalogAdapterETag {

  private static final String TABLE_PATH = "v1/namespaces/accounting/tables/my_table";
  private static final String TABLES_PATH = "v1/namespaces/accounting/tables";
  private static final String REGISTER_PATH = "v1/namespaces/accounting/register";
  private static final String STALE_METADATA_LOCATION =
      "file:///tmp/table/metadata/00001-a.metadata.json";
  private static final String METADATA_LOCATION =
      "file:///tmp/table/metadata/00002-b.metadata.json";
  private static final Map<String, String> DEFAULT_SNAPSHOT_PARAMS =
      ImmutableMap.of(
          RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER,
          RESTCatalogProperties.SnapshotMode.ALL.name().toLowerCase(Locale.ROOT));
  private static final String CURRENT_ETAG =
      ETagProvider.of(METADATA_LOCATION, DEFAULT_SNAPSHOT_PARAMS);
  private static final String STALE_ETAG =
      ETagProvider.of(STALE_METADATA_LOCATION, DEFAULT_SNAPSHOT_PARAMS);

  private Catalog catalog;
  private IcebergAuthorizer authorizer;
  private BaseTable table;
  private HMSCatalogAdapter adapter;
  private HttpServletResponse response;
  private StringWriter stringWriter;

  // Mocks a 2-snapshot Iceberg table, HMSCatalogAdapter, and HttpServletResponse writer.
  @BeforeEach
  void setup() throws Exception {
    catalog =
        Mockito.mock(
            Catalog.class,
            Mockito.withSettings().extraInterfaces(SupportsNamespaces.class, ViewCatalog.class));
    authorizer = Mockito.mock(IcebergAuthorizer.class);

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

    Snapshot snap1 = Mockito.mock(Snapshot.class);
    Mockito.when(snap1.snapshotId()).thenReturn(1L);
    Mockito.when(snap1.sequenceNumber()).thenReturn(1L);
    Mockito.when(snap1.timestampMillis()).thenReturn(1000L);

    Snapshot snap2 = Mockito.mock(Snapshot.class);
    Mockito.when(snap2.snapshotId()).thenReturn(2L);
    Mockito.when(snap2.sequenceNumber()).thenReturn(2L);
    Mockito.when(snap2.timestampMillis()).thenReturn(2000L);

    TableMetadata initialMetadata = TableMetadata.buildFromEmpty(2)
        .setLocation("file:///tmp/table")
        .addSchema(schema)
        .setDefaultPartitionSpec(PartitionSpec.unpartitioned())
        .setDefaultSortOrder(SortOrder.unsorted())
        .addSnapshot(snap1)
        .addSnapshot(snap2)
        .setBranchSnapshot(2L, SnapshotRef.MAIN_BRANCH)
        .discardChanges()
        .withMetadataLocation(METADATA_LOCATION)
        .build();

    table = Mockito.mock(BaseTable.class);
    TableOperations operations = Mockito.mock(TableOperations.class);
    Mockito.when(table.operations()).thenReturn(operations);
    Mockito.when(operations.current()).thenReturn(initialMetadata);
    Mockito.when(catalog.loadTable(Mockito.any(TableIdentifier.class))).thenReturn(table);

    adapter = new HMSCatalogAdapter("test_catalog", catalog, authorizer, null, List.of());

    response = Mockito.mock(HttpServletResponse.class);
    stringWriter = new StringWriter();
    Mockito.when(response.getWriter()).thenReturn(new PrintWriter(stringWriter));
  }

  @AfterEach
  void tearDown() {
    if (adapter != null) {
      adapter.close();
    }
  }

  // Returns a quoted ETag on default load and treats missing snapshots param as snapshots=all.
  @Test
  void testLoadTableSetsETagAndMatchesDefaultAllWhenSnapshotsOmitted() throws Exception {
    Assertions.assertTrue(
        CURRENT_ETAG.startsWith("\"") && CURRENT_ETAG.endsWith("\""),
        "ETag must be quoted per RFC 9110");

    // Default snapshots=all GET sets quoted ETag
    LoadTableResponse defaultRes = loadTable(Map.of(), DEFAULT_SNAPSHOT_PARAMS, response);
    Assertions.assertNotNull(defaultRes);
    Mockito.verify(response).setHeader("ETag", CURRENT_ETAG);

    // Omitted snapshots param defaults to ALL and returns 304 when matching ETag is sent
    HttpServletResponse omittedParamResp = mockResponse(new StringWriter());
    LoadTableResponse notModifiedRes =
        loadTable(Map.of("If-None-Match", CURRENT_ETAG), Map.of(), omittedParamResp);
    Assertions.assertNull(notModifiedRes, "Response must be null on 304 Not Modified");
    Mockito.verify(omittedParamResp).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
    Mockito.verify(omittedParamResp).setHeader("ETag", CURRENT_ETAG);
  }

  // Returns 200 with a new ETag when the client switches from snapshots=all to snapshots=refs.
  @Test
  void testLoadTableMissesWhenSnapshotModeChanges() throws Exception {
    Map<String, String> refsParams =
        Map.of(
            RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER,
            RESTCatalogProperties.SnapshotMode.REFS.name().toLowerCase(Locale.ROOT));
    String eTagRefs = ETagProvider.of(METADATA_LOCATION, refsParams);
    Assertions.assertNotEquals(CURRENT_ETAG, eTagRefs);

    LoadTableResponse res = loadTable(Map.of("If-None-Match", CURRENT_ETAG), refsParams, response);
    Assertions.assertNotNull(res);
    Mockito.verify(response, Mockito.never()).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
    Mockito.verify(response).setHeader("ETag", eTagRefs);
  }

  // Ignores an unquoted ETag header and returns 200 OK instead of 304 or 400.
  @Test
  void testLoadTableFallsBackTo200OnUnquotedIfNoneMatch() throws Exception {
    String unquotedETag = CURRENT_ETAG.replace("\"", "");

    LoadTableResponse res =
        loadTable(Map.of("If-None-Match", unquotedETag), DEFAULT_SNAPSHOT_PARAMS, response);

    Assertions.assertNotNull(res, "Malformed If-None-Match must fall back to 200 OK");
    Mockito.verify(response, Mockito.never()).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
    Mockito.verify(response, Mockito.never()).setStatus(HttpServletResponse.SC_BAD_REQUEST);
    Mockito.verify(response).setHeader("ETag", CURRENT_ETAG);
  }

  // Rejects If-None-Match: * with 400 Bad Request and omits the ETag header.
  @Test
  void testLoadTableRejectsWildcardIfNoneMatchWith400() throws Exception {
    LoadTableResponse res =
        loadTable(Map.of("If-None-Match", "*"), DEFAULT_SNAPSHOT_PARAMS, response);

    Assertions.assertNull(res, "Response must be null when If-None-Match is '*'");
    Mockito.verify(response).setStatus(HttpServletResponse.SC_BAD_REQUEST);
    Mockito.verify(response, Mockito.never()).setHeader(Mockito.eq("ETag"), Mockito.anyString());
    Assertions.assertTrue(stringWriter.toString().contains("BadRequestException"));
    Assertions.assertTrue(stringWriter.toString().contains(TableETags.WILDCARD_IF_NONE_MATCH_ERROR));
  }

  // Skips vended-credential generation on a 304 hit, but vends credentials on a 200 miss.
  @Test
  void testLoadTableSkipsCredentialVendingOn304AndVendsOn200() throws Exception {
    IcebergVendedCredentialProvider credentialProvider =
        Mockito.mock(IcebergVendedCredentialProvider.class);
    Credential vendedCred =
        ImmutableCredential.builder()
            .prefix("s3://bucket/table")
            .config(Map.of("s3.access-key-id", "test-key"))
            .build();
    Mockito.when(credentialProvider.vend(Mockito.anyString(), Mockito.any(), Mockito.any()))
        .thenReturn(List.of(vendedCred));

    try (HMSCatalogAdapter vendedAdapter =
        new HMSCatalogAdapter("test_catalog", catalog, authorizer, credentialProvider, List.of())) {
      // Matching ETag returns 304 without body and avoids credential vending
      LoadTableResponse cachedRes =
          vendedAdapter.execute(
              HTTPMethod.GET,
              TABLE_PATH,
              Set.of(AccessDelegationMode.VENDED_CREDENTIALS),
              Map.of("If-None-Match", CURRENT_ETAG),
              DEFAULT_SNAPSHOT_PARAMS,
              null,
              response);
      Assertions.assertNull(cachedRes);
      Mockito.verify(response).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
      Mockito.verify(response).setHeader("ETag", CURRENT_ETAG);
      Mockito.verify(credentialProvider, Mockito.never())
          .vend(Mockito.anyString(), Mockito.any(), Mockito.any());

      // Stale ETag falls back to 200 and attaches vended credentials
      HttpServletResponse okResponse = mockResponse(new StringWriter());
      LoadTableResponse freshRes =
          vendedAdapter.execute(
              HTTPMethod.GET,
              TABLE_PATH,
              Set.of(AccessDelegationMode.VENDED_CREDENTIALS),
              Map.of("If-None-Match", STALE_ETAG),
              DEFAULT_SNAPSHOT_PARAMS,
              null,
              okResponse);
      Assertions.assertNotNull(freshRes);
      Assertions.assertEquals(List.of(vendedCred), freshRes.credentials());
      Mockito.verify(okResponse).setHeader("ETag", CURRENT_ETAG);
      Mockito.verify(credentialProvider).vend(Mockito.anyString(), Mockito.any(), Mockito.any());
    }
  }

  // Returns 403 Forbidden before checking ETag or * when catalog authorization fails.
  @Test
  void testLoadTableAuthorizesBeforeETagCheck() throws Exception {
    Mockito.when(catalog.loadTable(Mockito.any(TableIdentifier.class)))
        .thenThrow(new ForbiddenException("Access denied"));
    assertLoadErrorBeforeETag(
        CURRENT_ETAG, HttpServletResponse.SC_FORBIDDEN, HttpServletResponse.SC_NOT_MODIFIED);
    assertLoadErrorBeforeETag(
        "*", HttpServletResponse.SC_FORBIDDEN, HttpServletResponse.SC_BAD_REQUEST);
  }

  // Returns 404 Not Found before checking ETag when the requested table does not exist.
  @Test
  void testLoadTableReturns404BeforeETagWhenMissing() throws Exception {
    Mockito.when(catalog.loadTable(Mockito.any(TableIdentifier.class)))
        .thenThrow(new NoSuchTableException("Table does not exist"));
    assertLoadErrorBeforeETag(
        CURRENT_ETAG, HttpServletResponse.SC_NOT_FOUND, HttpServletResponse.SC_NOT_MODIFIED);
  }

  // Attaches the table's ETag header to create, register, and update table responses.
  @Test
  void testCreateRegisterAndUpdateTableSetETagHeader() throws Exception {
    TableBuilder builder = Mockito.mock(TableBuilder.class, Mockito.RETURNS_SELF);
    Mockito.when(catalog.buildTable(Mockito.any(), Mockito.any())).thenReturn(builder);
    Mockito.when(builder.create()).thenReturn(table);
    CreateTableRequest createRequest =
        CreateTableRequest.builder()
            .withName("my_table")
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())))
            .build();
    assertPostSetsETag(TABLES_PATH, createRequest);

    Mockito.when(catalog.registerTable(Mockito.any(), Mockito.any(), Mockito.anyBoolean()))
        .thenReturn(table);
    Mockito.when(catalog.registerTable(Mockito.any(), Mockito.any())).thenReturn(table);
    RegisterTableRequest registerRequest = Mockito.mock(RegisterTableRequest.class);
    Mockito.when(registerRequest.name()).thenReturn("my_table");
    Mockito.when(registerRequest.metadataLocation()).thenReturn(METADATA_LOCATION);
    assertPostSetsETag(REGISTER_PATH, registerRequest);

    assertPostSetsETag(TABLE_PATH, new UpdateTableRequest(List.of(), List.of()));
  }

  // Leaves out the ETag header on stage-create since no metadata file exists yet.
  @Test
  void testStageCreateTableOmitsETagHeader() throws Exception {
    CreateTableRequest stageCreateRequest =
        CreateTableRequest.builder()
            .withName("staged_table")
            .withLocation("file:///tmp/staged_table")
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())))
            .stageCreate()
            .build();

    LoadTableResponse res =
        adapter.execute(
            HTTPMethod.POST, TABLES_PATH, Set.of(), Map.of(), null, stageCreateRequest, response);

    Assertions.assertNotNull(res);
    Assertions.assertNull(
        res.metadataLocation(), "Staged table creation must have null metadata location");
    Mockito.verify(response, Mockito.never()).setHeader(Mockito.eq("ETag"), Mockito.anyString());
  }

  // Matches If-None-Match case-insensitively in HMSCatalogServlet and returns an empty 304.
  @Test
  void testServletServiceReturns304OnCaseInsensitiveIfNoneMatch() throws Exception {
    Map<String, String[]> params = Map.of("snapshots", new String[] {"all"});
    for (String headerName : List.of("If-None-Match", "if-none-match", "IF-NONE-MATCH")) {
      HttpServletResponse notModifiedResp = Mockito.mock(HttpServletResponse.class);
      String body = serviceRequest("GET", params, Map.of(headerName, CURRENT_ETAG), notModifiedResp);
      Mockito.verify(notModifiedResp).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
      Mockito.verify(notModifiedResp).setHeader("ETag", CURRENT_ETAG);
      Assertions.assertEquals("", body, "Response body must be empty on 304");
    }
  }

  // Returns 200 OK with the JSON table metadata body when the servlet sees a stale ETag.
  @Test
  void testServletServiceReturns200WithBodyOnStaleETag() throws Exception {
    HttpServletResponse staleResp = Mockito.mock(HttpServletResponse.class);
    String okBody =
        serviceRequest(
            "GET",
            Map.of("snapshots", new String[] {"all"}),
            Map.of("If-None-Match", STALE_ETAG),
            staleResp);
    Mockito.verify(staleResp, Mockito.never()).setStatus(HttpServletResponse.SC_NOT_MODIFIED);
    Mockito.verify(staleResp).setHeader("ETag", CURRENT_ETAG);
    Assertions.assertTrue(
        okBody.contains("metadata-location"),
        "Response body must contain table metadata JSON on 200 OK");
  }

  // Returns 204 No Content with an empty body for HEAD (exists) and DELETE (drop) requests.
  @Test
  void testServletServiceReturns204OnVoidOperations() throws Exception {
    Mockito.when(catalog.tableExists(Mockito.any())).thenReturn(true);
    Mockito.when(catalog.dropTable(Mockito.any(), Mockito.anyBoolean())).thenReturn(true);

    for (String method : List.of("HEAD", "DELETE")) {
      HttpServletResponse voidResp = Mockito.mock(HttpServletResponse.class);
      String body = serviceRequest(method, Map.of(), Map.of(), voidResp);
      Mockito.verify(voidResp).setStatus(HttpServletResponse.SC_NO_CONTENT);
      Assertions.assertEquals("", body, "Response body must be empty on 204");
    }
  }

  private LoadTableResponse loadTable(
      Map<String, String> headers, Map<String, String> queryParams, HttpServletResponse resp)
      throws Exception {
    return adapter.execute(HTTPMethod.GET, TABLE_PATH, Set.of(), headers, queryParams, null, resp);
  }

  private void assertLoadErrorBeforeETag(
      String ifNoneMatch, int expectedStatus, int unexpectedStatus) throws Exception {
    HttpServletResponse resp = mockResponse(new StringWriter());
    LoadTableResponse res =
        loadTable(Map.of("If-None-Match", ifNoneMatch), DEFAULT_SNAPSHOT_PARAMS, resp);
    Assertions.assertNull(res);
    Mockito.verify(resp).setStatus(expectedStatus);
    Mockito.verify(resp, Mockito.never()).setStatus(unexpectedStatus);
    Mockito.verify(resp, Mockito.never()).setHeader(Mockito.eq("ETag"), Mockito.anyString());
  }

  private void assertPostSetsETag(String path, Object body) throws Exception {
    HttpServletResponse resp = mockResponse(new StringWriter());
    LoadTableResponse res =
        adapter.execute(HTTPMethod.POST, path, Set.of(), Map.of(), null, body, resp);
    Assertions.assertNotNull(res);
    Mockito.verify(resp).setHeader("ETag", CURRENT_ETAG);
  }

  private String serviceRequest(
      String method,
      Map<String, String[]> queryParams,
      Map<String, String> headers,
      HttpServletResponse servletResponse)
      throws Exception {
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.when(request.getMethod()).thenReturn(method);
    Mockito.when(request.getPathInfo()).thenReturn("/" + TABLE_PATH);
    Mockito.when(request.getParameterMap()).thenReturn(queryParams);
    Mockito.when(request.getHeaderNames()).thenReturn(Collections.enumeration(headers.keySet()));
    headers.forEach((name, value) -> Mockito.when(request.getHeader(name)).thenReturn(value));

    StringWriter out = new StringWriter();
    Mockito.when(servletResponse.getWriter()).thenReturn(new PrintWriter(out));
    new HMSCatalogServlet(adapter).service(request, servletResponse);
    return out.toString();
  }

  private static HttpServletResponse mockResponse(StringWriter out) throws Exception {
    HttpServletResponse servletResponse = Mockito.mock(HttpServletResponse.class);
    Mockito.when(servletResponse.getWriter()).thenReturn(new PrintWriter(out));
    return servletResponse;
  }
}
