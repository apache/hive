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

import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import javax.servlet.http.HttpServletResponse;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.hive.HiveCatalogHandshake;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * The HMS REST catalog answers the handshake nonce of a config request with the guarantees it enforces (see
 * {@link HiveCatalogHandshake}).
 */
class TestHMSCatalogAdapterHandshake {
  private HMSCatalogAdapter adapter;
  private HttpServletResponse response;

  @BeforeEach
  void setup() {
    adapter = new HMSCatalogAdapter("test", Mockito.mock(HiveCatalog.class), null, null, Collections.emptyList());
    response = Mockito.mock(HttpServletResponse.class);
  }

  @AfterEach
  void tearDown() {
    adapter.close();
  }

  private ConfigResponse config(String nonce) throws Exception {
    ConfigResponse config =
        adapter.execute(HTTPMethod.GET, "v1/config", Set.of(), nonce, Map.of(), null, response);
    Assertions.assertNotNull(config);
    return config;
  }

  @Test
  void configProvesGuarantees() throws Exception {
    String nonce = HiveCatalogHandshake.newNonce();
    Assertions.assertEquals(EnumSet.allOf(HiveCatalogHandshake.Capability.class),
        HiveCatalogHandshake.verify(nonce, config(nonce).merge(Map.of())));
  }

  @Test
  void sameKeyNewSignaturePerNonce() throws Exception {
    Map<String, String> first = config(HiveCatalogHandshake.newNonce()).overrides();
    Map<String, String> second = config(HiveCatalogHandshake.newNonce()).overrides();
    Assertions.assertEquals(first.get(HiveCatalogHandshake.PUBLIC_KEY_PROPERTY),
        second.get(HiveCatalogHandshake.PUBLIC_KEY_PROPERTY));
    Assertions.assertNotEquals(first.get(HiveCatalogHandshake.SIGNATURE_PROPERTY),
        second.get(HiveCatalogHandshake.SIGNATURE_PROPERTY));
  }

  @Test
  void noNonceNoAnswer() throws Exception {
    Assertions.assertTrue(config(null).overrides().isEmpty());
  }

  @Test
  void malformedNonceNoAnswer() throws Exception {
    Assertions.assertTrue(config("not a nonce").overrides().isEmpty());
  }
}
