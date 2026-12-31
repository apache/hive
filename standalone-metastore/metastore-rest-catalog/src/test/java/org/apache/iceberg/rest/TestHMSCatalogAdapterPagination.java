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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import javax.servlet.http.HttpServletResponse;

class TestHMSCatalogAdapterPagination {

  private HMSCatalogAdapter adapter;
  private HttpServletResponse response;
  private StringWriter stringWriter;

  @BeforeEach
  void setup() throws Exception {
    Catalog catalog =
        Mockito.mock(
            Catalog.class,
            Mockito.withSettings().extraInterfaces(SupportsNamespaces.class, ViewCatalog.class));
    SupportsNamespaces nsCatalog = (SupportsNamespaces) catalog;
    List<Namespace> fakeNamespaces =
        Arrays.asList(
            Namespace.of("db1"),
            Namespace.of("db2"),
            Namespace.of("db3"),
            Namespace.of("db4"),
            Namespace.of("db5"));
    Mockito.when(nsCatalog.listNamespaces()).thenReturn(fakeNamespaces);
    Mockito.when(nsCatalog.listNamespaces(Mockito.any())).thenReturn(fakeNamespaces);

    adapter = new HMSCatalogAdapter("test", catalog, null, null, Collections.emptyList());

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

  @Test
  void testUnpaginatedRequest() throws Exception {
    // Missing pageSize (should call unpaginated and succeed without NumberFormatException)
    Map<String, String> vars = ImmutableMap.of("pageToken", "0");
    ListNamespacesResponse res =
        adapter.execute(HTTPMethod.GET, "v1/namespaces", Set.of(), vars, null, null, response);

    if (res == null) {
      System.err.println("Error output: " + stringWriter);
    }
    Assertions.assertNotNull(res, "Response should not be null");
    Assertions.assertEquals(5, res.namespaces().size(), "Should return all 5 unpaginated");
  }

  @Test
  void testPaginatedRequest() throws Exception {
    // Both pageToken and pageSize (should call paginated and slice without errors)
    Map<String, String> vars = ImmutableMap.of("pageToken", "0", "pageSize", "2");
    ListNamespacesResponse res =
        adapter.execute(HTTPMethod.GET, "v1/namespaces", Set.of(), vars, null, null, response);

    Assertions.assertNotNull(res, "Response should not be null");
    Assertions.assertEquals(2, res.namespaces().size(), "Should return exactly 2 paginated items");
  }

  @Test
  void testPaginatedRequestWithoutToken() throws Exception {
    // pageSize without pageToken
    Map<String, String> vars = ImmutableMap.of("pageSize", "2");
    ListNamespacesResponse res =
        adapter.execute(HTTPMethod.GET, "v1/namespaces", Set.of(), vars, null, null, response);

    Assertions.assertNotNull(res, "Response should not be null");
    Assertions.assertEquals(2, res.namespaces().size(), "Should return exactly 2 paginated items");
  }

  @Test
  void testInvalidPageSize() throws Exception {
    // Invalid pageSize (should return null and write error to response)
    Map<String, String> vars = ImmutableMap.of("pageSize", "invalid");
    ListNamespacesResponse res =
        adapter.execute(HTTPMethod.GET, "v1/namespaces", Set.of(), vars, null, null, response);

    Assertions.assertNull(res, "Response should be null because it encountered an error");
    Assertions.assertTrue(
        stringWriter.toString().contains("must be a positive integer"),
        "Error output should contain the Preconditions error message");
  }
}
