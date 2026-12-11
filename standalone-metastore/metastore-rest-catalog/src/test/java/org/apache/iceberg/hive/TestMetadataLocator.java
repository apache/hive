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

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.GetProjectionsSpec;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.ClientPool;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.thrift.TException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests the projections {@link MetadataLocator} sends to the metastore.
 */
class TestMetadataLocator {
  private static final TableIdentifier IDENT = TableIdentifier.of("db", "tbl");
  private static final String LOCATION = "s3://bucket/db/tbl/metadata/00001.metadata.json";

  private IMetaStoreClient client;
  private MetadataLocator locator;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setup() throws Exception {
    client = mock(IMetaStoreClient.class);
    ClientPool<IMetaStoreClient, TException> pool = mock(ClientPool.class);
    when(pool.run(any())).thenAnswer(invocation ->
        ((ClientPool.Action<Object, IMetaStoreClient, TException>) invocation.getArgument(0)).run(client));
    HiveCatalog catalog = mock(HiveCatalog.class);
    when(catalog.clientPool()).thenReturn(pool);
    when(catalog.name()).thenReturn("hive");
    when(catalog.isValidIdentifier(any())).thenReturn(true);
    locator = new MetadataLocator(catalog);
  }

  private static Table icebergTable() {
    Map<String, String> params = new HashMap<>();
    params.put(BaseMetastoreTableOperations.TABLE_TYPE_PROP, BaseMetastoreTableOperations.ICEBERG_TABLE_TYPE_VALUE);
    params.put(BaseMetastoreTableOperations.METADATA_LOCATION_PROP, LOCATION);
    Table table = new Table();
    table.setDbName("db");
    table.setTableName("tbl");
    table.setTableType("EXTERNAL_TABLE");
    table.setParameters(params);
    return table;
  }

  private List<List<String>> requestedFieldLists(int calls) throws TException {
    ArgumentCaptor<GetProjectionsSpec> specs = ArgumentCaptor.forClass(GetProjectionsSpec.class);
    verify(client, times(calls)).getTables(anyString(), anyString(), anyList(), specs.capture());
    return specs.getAllValues().stream().map(GetProjectionsSpec::getFieldList).toList();
  }

  @Test
  void testNarrowProjection() throws Exception {
    when(client.getTables(anyString(), anyString(), anyList(), any())).thenReturn(List.of(icebergTable()));

    assertThat(locator.getLocation(IDENT)).isEqualTo(LOCATION);
    assertThat(requestedFieldLists(1).get(0)).containsExactly(
        "dbName", "tableName", "owner", "ownerType", "tableType",
        "parameters.table_type", "parameters.metadata_location");
  }

  @Test
  void testFallbackWhenProjectionRejected() throws Exception {
    when(client.getTables(anyString(), anyString(), anyList(), any()))
        .thenThrow(new MetaException("Invalid table fields in the projection spec[parameters.table_type]"))
        .thenReturn(List.of(icebergTable()));

    assertThat(locator.getLocation(IDENT)).isEqualTo(LOCATION);
    // The rejection is remembered: the next lookup goes straight to the fallback projection.
    assertThat(locator.getLocation(IDENT)).isEqualTo(LOCATION);
    List<List<String>> fields = requestedFieldLists(3);
    assertThat(fields.get(0)).contains("parameters.metadata_location");
    assertThat(fields.get(1)).isEqualTo(Collections.singletonList("parameters"));
    assertThat(fields.get(2)).isEqualTo(Collections.singletonList("parameters"));
  }

  @Test
  void testOtherMetaExceptionIsNotSwallowed() throws Exception {
    when(client.getTables(anyString(), anyString(), anyList(), any()))
        .thenThrow(new MetaException("backing database unavailable"));

    assertThatThrownBy(() -> locator.getLocation(IDENT)).isInstanceOf(RuntimeException.class);
    requestedFieldLists(1);
  }

  @Test
  void testTableWithoutLocation() throws Exception {
    Table table = icebergTable();
    table.setParameters(new HashMap<>());
    when(client.getTables(anyString(), anyString(), anyList(), any())).thenReturn(List.of(table));

    assertThat(locator.getLocation(IDENT)).isNull();
  }
}
