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
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** ETag support for freshness-aware table loading in the Iceberg REST Catalog. */
final class TableETags {

  private static final Logger LOG = LoggerFactory.getLogger(TableETags.class);

  static final String ETAG = "ETag";
  static final String IF_NONE_MATCH = "If-None-Match";
  static final String WILDCARD_IF_NONE_MATCH_ERROR = "If-None-Match may not take the value of '*'";

  private static final String WILDCARD = "*";
  // Matches an RFC 9110 entity-tag and captures the inner tag value (e.g. "abc" or W/"abc" -> abc).
  private static final String ENTITY_TAG_REGEX = "(?:W/)?\"([^\"]*)\"";
  private static final Pattern ENTITY_TAG_PATTERN = Pattern.compile(ENTITY_TAG_REGEX);
  // Matches comma-separated entity-tags with optional whitespace (e.g. W/"a", "b,c", "d").
  private static final Pattern ENTITY_TAG_LIST_PATTERN =
      Pattern.compile(
          String.format("(?:%s[ \\t]*,[ \\t]*)*%s", ENTITY_TAG_REGEX, ENTITY_TAG_REGEX));

  private TableETags() {}

  /**
   * Computes an ETag from {@code metadataLocation} and normalized query params, or {@code null}.
   */
  static String computeETag(
      String metadataLocation,
      Map<String, String> queryParams,
      RESTCatalogProperties.SnapshotMode mode) {
    if (StringUtils.isEmpty(metadataLocation)) {
      return null;
    }
    Map<String, String> params = queryParams == null ? new HashMap<>() : new HashMap<>(queryParams);
    params.put(
        RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER, mode.name().toLowerCase(Locale.ROOT));
    return ETagProvider.of(metadataLocation, params);
  }

  /** Attaches the default {@code ETag} header when {@code response} has a metadata location. */
  static void attachETagHeader(LoadTableResponse response, Map<String, String> responseHeaders) {
    if (response != null && responseHeaders != null) {
      String eTag =
          computeETag(
              response.metadataLocation(),
              Map.of(),
              RESTCatalogProperties.SNAPSHOT_LOADING_MODE_DEFAULT);
      if (eTag != null) {
        responseHeaders.put(ETAG, eTag);
      }
    }
  }

  /** Returns true if {@code headerValue} is the wildcard {@code "*"}. */
  static boolean isWildcard(String headerValue) {
    return WILDCARD.equals(StringUtils.stripToEmpty(headerValue));
  }

  /** Returns true if {@code headerValue} matches {@code eTag} via RFC 9110 weak comparison. */
  static boolean matchesETag(String headerValue, String eTag) {
    // Missing header or empty server ETag means no cache hit; serve 200 OK.
    if (StringUtils.isBlank(headerValue) || StringUtils.isEmpty(eTag)) {
      return false;
    }
    String value = headerValue.strip();
    // Ignore non-ETag headers (such as malformed values) so reads fall back to 200 OK.
    if (!ENTITY_TAG_LIST_PATTERN.matcher(value).matches()) {
      LOG.debug("Ignoring malformed {} header: {}", IF_NONE_MATCH, value);
      return false;
    }
    // Compare inner tag values without W/ so strong and weak ETags match per RFC 9110.
    Matcher target = ENTITY_TAG_PATTERN.matcher(eTag);
    return target.matches()
        && ENTITY_TAG_PATTERN
            .matcher(value)
            .results()
            .anyMatch(match -> target.group(1).equals(match.group(1)));
  }
}
