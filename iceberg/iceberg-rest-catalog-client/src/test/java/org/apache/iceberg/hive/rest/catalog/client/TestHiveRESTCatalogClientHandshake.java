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

package org.apache.iceberg.hive.rest.catalog.client;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.hive.HiveCatalogHandshake;
import org.apache.iceberg.hive.HiveCatalogHandshake.Capability;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.view.View;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

/**
 * {@link HiveRESTCatalogClient} trusts the view properties a catalog reports only for the guarantees the catalog
 * proved when connecting (see {@link HiveCatalogHandshake}): {@link HiveCatalog#VIEW_AUTHORIZED_PROPERTY} with
 * {@link Capability#VIEW_AUTHORIZATION}, {@link HiveCatalog#HMS_TABLE_OWNER} with {@link Capability#OWNER}.
 */
class TestHiveRESTCatalogClientHandshake {
  private static final String CATALOG = "hive";
  private static final String REPORTED_OWNER = "admin";

  private MockedStatic<CatalogUtil> catalogUtil;
  private RESTCatalog restCatalog;

  @BeforeEach
  void before() {
    restCatalog = Mockito.mock(RESTCatalog.class);
    Mockito.doReturn(CATALOG).when(restCatalog).name();
    Mockito.doThrow(new NoSuchTableException("not a table")).when(restCatalog).loadTable(any());
    catalogUtil = Mockito.mockStatic(CatalogUtil.class);
  }

  @AfterEach
  void after() {
    catalogUtil.close();
  }

  /**
   * Connects a client to a catalog whose config response is computed from the client properties.
   *
   * @param server the config properties the catalog returns, given the client properties (holding the nonce header)
   */
  private HiveRESTCatalogClient connect(UnaryOperator<Map<String, String>> server) {
    catalogUtil.when(() -> CatalogUtil.buildIcebergCatalog(any(), any(), any())).thenAnswer(invocation -> {
      Map<String, String> clientProperties = invocation.getArgument(1);
      Mockito.doReturn(server.apply(clientProperties)).when(restCatalog).properties();
      return restCatalog;
    });
    Configuration conf = new Configuration();
    conf.set("iceberg.catalog", CATALOG);
    conf.set("iceberg.catalog." + CATALOG + ".uri", "http://localhost");
    return new HiveRESTCatalogClient(conf);
  }

  /** A catalog answering the handshake with the given guarantees. */
  private static UnaryOperator<Map<String, String>> answering(Set<Capability> capabilities) {
    HiveCatalogHandshake.Signer signer = HiveCatalogHandshake.newSigner(capabilities);
    return properties -> withAnswer(properties, signer.answer(properties.get(HiveCatalogHandshake.NONCE_PROPERTY)));
  }

  private static Map<String, String> withAnswer(Map<String, String> properties, Map<String, String> answer) {
    Map<String, String> merged = Maps.newHashMap(properties);
    merged.putAll(answer);
    return merged;
  }

  /**
   * Loads a view whose properties report it authorized and owned by {@link #REPORTED_OWNER}, as a client can write
   * into a catalog that stores them.
   */
  private Table loadForgedView(HiveRESTCatalogClient client) throws Exception {
    View view = Mockito.mock(View.class);
    Mockito.doReturn(Map.of(
        HiveCatalog.VIEW_AUTHORIZED_PROPERTY, "true",
        HiveCatalog.HMS_TABLE_OWNER, REPORTED_OWNER)).when(view).properties();
    Mockito.doReturn(view).when(restCatalog).loadView(any());
    GetTableRequest request = new GetTableRequest("db", "pwn");
    request.setCatName(CATALOG);
    return client.getTable(request);
  }

  @Test
  void unprovenCatalogIsNotTrusted() throws Exception {
    Table view = loadForgedView(connect(properties -> properties));
    assertThat(view.getParameters()).containsEntry(HiveCatalog.HMS_VIEW_AUTHORIZED, "false");
    assertThat(view.getOwner()).isNull();
  }

  @Test
  void replayedAnswerIsNotTrusted() throws Exception {
    // An answer obtained from the HMS REST catalog on another connection, copied into the config of this catalog
    Map<String, String> copied =
        HiveCatalogHandshake.newSigner(EnumSet.allOf(Capability.class)).answer(HiveCatalogHandshake.newNonce());
    Table view = loadForgedView(connect(properties -> withAnswer(properties, copied)));
    assertThat(view.getParameters()).containsEntry(HiveCatalog.HMS_VIEW_AUTHORIZED, "false");
    assertThat(view.getOwner()).isNull();
  }

  @Test
  void provenCatalogIsTrusted() throws Exception {
    Table view = loadForgedView(connect(answering(EnumSet.allOf(Capability.class))));
    assertThat(view.getParameters()).doesNotContainKey(HiveCatalog.HMS_VIEW_AUTHORIZED);
    assertThat(view.getOwner()).isEqualTo(REPORTED_OWNER);
  }

  @Test
  void ownerNeedsOwnerGuarantee() throws Exception {
    Table view = loadForgedView(connect(answering(EnumSet.of(Capability.VIEW_AUTHORIZATION))));
    assertThat(view.getParameters()).doesNotContainKey(HiveCatalog.HMS_VIEW_AUTHORIZED);
    assertThat(view.getOwner()).isNull();
  }

  @Test
  void markerNeedsViewAuthorizationGuarantee() throws Exception {
    Table view = loadForgedView(connect(answering(EnumSet.of(Capability.OWNER))));
    assertThat(view.getParameters()).containsEntry(HiveCatalog.HMS_VIEW_AUTHORIZED, "false");
    assertThat(view.getOwner()).isEqualTo(REPORTED_OWNER);
  }

  @Test
  void freshNoncePerConnection() {
    List<String> nonces = Lists.newArrayList();
    connect(properties -> {
      nonces.add(properties.get(HiveCatalogHandshake.NONCE_PROPERTY));
      return properties;
    }).reconnect();
    assertThat(nonces).hasSize(2).doesNotHaveDuplicates();
  }
}
