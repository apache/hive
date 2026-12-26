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

import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

class TestTableETags {

  private static final String V1_METADATA = "s3://bucket/wh/db/tbl/metadata/00001-a.metadata.json";
  private static final String V2_METADATA = "s3://bucket/wh/db/tbl/metadata/00002-b.metadata.json";
  private static final String V1_ETAG =
      TableETags.computeETag(V1_METADATA, Map.of(), RESTCatalogProperties.SnapshotMode.ALL);
  private static final String V2_ETAG =
      TableETags.computeETag(V2_METADATA, Map.of(), RESTCatalogProperties.SnapshotMode.ALL);

  // Matches equal, W/ weak, and comma-separated ETags, while rejecting stale or different-mode tags.
  @Test
  void testETagMatchingWeakAndMultiTag() {
    Assertions.assertTrue(TableETags.matchesETag(V2_ETAG, V2_ETAG));
    Assertions.assertFalse(TableETags.matchesETag(V2_ETAG, V1_ETAG));

    // Proxy-added W/ weakness indicator matches strong server ETag per RFC 9110 weak comparison
    Assertions.assertTrue(TableETags.matchesETag("W/" + V2_ETAG, V2_ETAG));
    Assertions.assertTrue(TableETags.matchesETag(V2_ETAG, "W/" + V2_ETAG));

    // Multi-tag list containing a stale snapshot's ETag alongside the current snapshot's ETag
    String multiHeader = V1_ETAG + " , \t" + V2_ETAG;
    Assertions.assertTrue(TableETags.matchesETag(multiHeader, V2_ETAG));
    Assertions.assertFalse(
        TableETags.matchesETag(
            multiHeader,
            TableETags.computeETag(
                V2_METADATA, Map.of(), RESTCatalogProperties.SnapshotMode.REFS)));
  }

  // Ignores null, blank, or malformed If-None-Match headers so loads safely fall back to 200 OK.
  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        "   ",
        "unquoted-etag",
        "\"unclosed-quote",
        "w/\"weak-lowercase\"",
        "W/*",
        "*, \"90b8ad4e\""
      })
  void testNullAndMalformedIfNoneMatchHeadersDoNotMatch(String malformedHeader) {
    Assertions.assertFalse(TableETags.isWildcard(null));
    Assertions.assertFalse(TableETags.matchesETag(null, V2_ETAG));
    Assertions.assertFalse(TableETags.isWildcard(malformedHeader));
    Assertions.assertFalse(TableETags.matchesETag(malformedHeader, V2_ETAG));
  }

  // Detects wildcard * (with surrounding spaces) in isWildcard without matching it as an ETag.
  @Test
  void testWildcardDetection() {
    Assertions.assertTrue(TableETags.isWildcard("*"));
    Assertions.assertTrue(TableETags.isWildcard(" * "));
    Assertions.assertFalse(TableETags.matchesETag("*", V2_ETAG));
  }

  // Hashes metadata location, normalized snapshot mode, and extra query params into a quoted ETag.
  @Test
  void testComputeETagNormalizesSnapshotModeAndPreservesExtraParams() {
    Assertions.assertNull(
        TableETags.computeETag(null, Map.of(), RESTCatalogProperties.SnapshotMode.ALL));
    Assertions.assertNull(
        TableETags.computeETag("", Map.of(), RESTCatalogProperties.SnapshotMode.ALL));

    String eTagAllExplicit =
        TableETags.computeETag(
            V1_METADATA, Map.of("snapshots", "ALL"), RESTCatalogProperties.SnapshotMode.ALL);
    String eTagRefs =
        TableETags.computeETag(V1_METADATA, Map.of(), RESTCatalogProperties.SnapshotMode.REFS);
    String eTagWithExtra =
        TableETags.computeETag(
            V1_METADATA, Map.of("referenced-by", "view_a"), RESTCatalogProperties.SnapshotMode.ALL);

    Assertions.assertTrue(V1_ETAG.startsWith("\"") && V1_ETAG.endsWith("\""));
    Assertions.assertEquals(V1_ETAG, eTagAllExplicit);
    Assertions.assertNotEquals(V1_ETAG, eTagRefs);
    Assertions.assertNotEquals(V1_ETAG, eTagWithExtra);
  }

  // Safely skips null or empty inputs and sets the default ETag header on valid table responses.
  @Test
  void testAttachETagHeaderNullAndEmptySafe() {
    Map<String, String> headers = new HashMap<>();
    TableETags.attachETagHeader(null, headers);
    Assertions.assertTrue(headers.isEmpty());

    LoadTableResponse valid = Mockito.mock(LoadTableResponse.class);
    Mockito.when(valid.metadataLocation()).thenReturn(V1_METADATA);
    TableETags.attachETagHeader(valid, null);

    LoadTableResponse emptyLoc = Mockito.mock(LoadTableResponse.class);
    Mockito.when(emptyLoc.metadataLocation()).thenReturn("");
    TableETags.attachETagHeader(emptyLoc, headers);
    Assertions.assertTrue(headers.isEmpty());

    TableETags.attachETagHeader(valid, headers);
    Assertions.assertEquals(V1_ETAG, headers.get(TableETags.ETAG));
  }
}
