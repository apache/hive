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

package org.apache.hadoop.hive.ql.ddl.table.info.desc;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyShort;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.GetPartitionsRequest;
import org.apache.hadoop.hive.metastore.api.GetPartitionsResponse;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.PartitionSpec;
import org.apache.hadoop.hive.metastore.api.PartitionSpecWithSharedSD;
import org.apache.hadoop.hive.metastore.api.PartitionWithoutSD;
import org.apache.hadoop.hive.metastore.api.SQLAllTableConstraints;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.client.builder.TableBuilder;
import org.apache.hadoop.hive.ql.ddl.DDLOperationContext;
import org.apache.hadoop.hive.ql.log.PerfLogger;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.plan.ColStatistics;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.hadoop.hive.ql.stats.StatsUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

/**
 * Tests for DescTableOperation with minimal mocking to reach line 252
 * where null Range values are handled.
 */
class TestDescTableOperation {

  @ParameterizedTest(name = "{0}")
  @MethodSource("rangeTestCases")
  void testGetColumnDataForPartitionKeyColumnDifferentRanges(
      String testName,
      Number minValue,
      Number maxValue,
      String expectedMinValue,
      String expectedMaxValue) throws Exception {

    // minimally possible mocking to pass (DDLOperationContext context, DescTableDesc desc) to the constructor
    try (MockedStatic<SessionState> sessionState = mockStatic(SessionState.class);
         MockedStatic<StatsUtils> statsUtils = mockStatic(StatsUtils.class)) {
      DDLOperationContext mockContext = mock(DDLOperationContext.class);
      DescTableDesc mockDesc = mock(DescTableDesc.class);
      Hive mockDb = mock(Hive.class);
      Table mockTable = mock(Table.class);
      HiveConf mockConf = new HiveConf();
      SessionState mockSessionState = mock(SessionState.class);

      sessionState.when(SessionState::get).thenReturn(mockSessionState);
      when(mockSessionState.isHiveServerQuery()).thenReturn(false);

      TableName tableName = new TableName("hive", "testdb", "testtable");
      when(mockDesc.getTableName()).thenReturn(tableName);
      when(mockDesc.getPartitionSpec()).thenReturn(null);
      when(mockDesc.getResFile()).thenReturn("/tmp/test-result.txt");
      when(mockContext.getConf()).thenReturn(mockConf);
      when(mockContext.getDb()).thenReturn(mockDb);
      when(mockDb.getTable(eq("testdb"), eq("testtable"), any(), anyBoolean(), anyBoolean(), anyBoolean()))
          .thenReturn(mockTable);
      when(mockDesc.getColumnPath()).thenReturn("testdb.testtable.partition_col");
      when(mockDesc.isFormatted()).thenReturn(true);
      when(mockTable.isPartitioned()).thenReturn(true);
      when(mockTable.isPartitionKey("partition_col")).thenReturn(true);

      FieldSchema partitionCol = new FieldSchema("partition_col", "int", "partition column");
      when(mockTable.getPartColByName("partition_col")).thenReturn(partitionCol);

      // Create ColStatistics with the test's Range values
      ColStatistics colStats = new ColStatistics("partition_col", "int");
      colStats.setRange(minValue, maxValue);
      colStats.setNumNulls(0);
      colStats.setCountDistint(100);
      colStats.setAvgColLen(4);

      statsUtils.when(() -> StatsUtils.checkCanProvideColumnStats(any())).thenReturn(true);
      statsUtils.when(() -> StatsUtils.getColStatsForPartCol(any(), any(), any())).thenReturn(colStats);

      // Capture the ColStatistics passed to fillColumnStatisticsData
      ArgumentCaptor<ColStatistics> colStatsCaptor = ArgumentCaptor.forClass(ColStatistics.class);
      statsUtils.when(() -> StatsUtils.fillColumnStatisticsData(any(ColumnStatisticsData.class),
          colStatsCaptor.capture(), any(String.class))).thenCallRealMethod();

      DescTableOperation operation = new DescTableOperation(mockContext, mockDesc);

      // Execute - should no longer throw NullPointerException with null values of minValue or maxValue
      assertDoesNotThrow(operation::execute,
          "Should handle Range with null minValue and maxValue without NPE");

      // Verify that the ColStatistics.Range values were correctly passed
      ColStatistics capturedCs = colStatsCaptor.getValue();
      ColStatistics.Range capturedRange = capturedCs.getRange();
      String actualMin = capturedRange != null && capturedRange.minValue != null
          ? capturedRange.minValue.toString() : null;
      String actualMax = capturedRange != null && capturedRange.maxValue != null
          ? capturedRange.maxValue.toString() : null;
      assertEquals(expectedMinValue, actualMin, "minValue should be " + expectedMinValue);
      assertEquals(expectedMaxValue, actualMax, "maxValue should be " + expectedMaxValue);
    }
  }

  static Stream<Arguments> rangeTestCases() {
    return Stream.of(
      Arguments.of("BothNull", null, null, null, null),
      Arguments.of("MinNull", null, 100, null, "100"),
      Arguments.of("MaxNull", 100, null, "100", null),
      Arguments.of("NeitherNull", 100, 200, "100", "200")
    );
  }

  /** Projects only parameters/values and aggregates basic stats for table DESC FORMATTED. */
  @Test
  void testDescFormattedProjectsParamsAndValues(@TempDir Path tempDir) throws Exception {
    List<PartitionWithoutSD> parts = List.of(
        partitionWithoutSd("2025-01-01", createBasicStatsParams("2", "100", "400", "512")),
        partitionWithoutSd("2025-01-02", createBasicStatsParams("3", "150", "600", "768")));

    assertDescFormattedBasicStats(tempDir, parts, "2", true);
  }

  /** Handles null partition parameters in DESC FORMATTED */
  @Test
  void testDescFormattedWithNullPartitionParams(@TempDir Path tempDir) throws Exception {
    List<PartitionWithoutSD> parts = List.of(
        partitionWithoutSd("2025-01-01", createBasicStatsParams("2", "100", "400", "512")),
        partitionWithoutSd("2025-01-02", createBasicStatsParams("3", "150", "600", "768")),
        partitionWithoutSd("2025-01-03", null));

    assertDescFormattedBasicStats(tempDir, parts, "3", false);
  }

  /** Projects only values when computing stats for partition-column DESC FORMATTED. */
  @Test
  void testDescFormattedPartColProjectsValues(@TempDir Path tempDir) throws Exception {
    List<PartitionWithoutSD> parts = List.of(
        partitionWithoutSd("10", null),
        partitionWithoutSd("25", null));

    Table table = createPartitionedTable(tempDir, "int");
    ArgumentCaptor<GetPartitionsRequest> requestCaptor =
        ArgumentCaptor.forClass(GetPartitionsRequest.class);
    String formattedOutput = executeDescribeFormatted(
        tempDir, table, "testdb.testtable.ds", parts, requestCaptor);

    for (GetPartitionsRequest capturedRequest : requestCaptor.getAllValues()) {
      assertEquals("hive", capturedRequest.getCatName());
      assertEquals(List.of("catName", "dbName", "tableName", "values"),
          capturedRequest.getProjectionSpec().getFieldList());
    }
    assertEquals("{\"COLUMN_STATS\":{\"ds\":\"true\"}}",
        table.getParameters().get(StatsSetupConst.COLUMN_STATS_ACCURATE));
    assertTrue(formattedOutput.contains("10"));
    assertTrue(formattedOutput.contains("25"));
    assertTrue(formattedOutput.contains("COLUMN_STATS_ACCURATE"));
  }

  private void assertDescFormattedBasicStats(Path tempDir, List<PartitionWithoutSD> parts,
      String expectedNumPartitions, boolean expectAccurate) throws Exception {
    Table table = createPartitionedTable(tempDir, "string");
    ArgumentCaptor<GetPartitionsRequest> requestCaptor =
        ArgumentCaptor.forClass(GetPartitionsRequest.class);
    String formattedOutput = executeDescribeFormatted(tempDir, table, null, parts, requestCaptor);

    GetPartitionsRequest capturedRequest = requestCaptor.getValue();
    assertEquals("hive", capturedRequest.getCatName());
    assertEquals("testdb", capturedRequest.getDbName());
    assertEquals("testtable", capturedRequest.getTblName());
    assertEquals(List.of("catName", "dbName", "tableName", "parameters", "values"),
        capturedRequest.getProjectionSpec().getFieldList());

    assertEquals(expectedNumPartitions, table.getParameters().get(StatsSetupConst.NUM_PARTITIONS));
    assertEquals("5", table.getParameters().get(StatsSetupConst.NUM_FILES));
    assertEquals("250", table.getParameters().get(StatsSetupConst.ROW_COUNT));
    assertEquals("1000", table.getParameters().get(StatsSetupConst.RAW_DATA_SIZE));
    assertEquals("1280", table.getParameters().get(StatsSetupConst.TOTAL_SIZE));
    if (expectAccurate) {
      assertEquals("{\"BASIC_STATS\":\"true\"}",
          table.getParameters().get(StatsSetupConst.COLUMN_STATS_ACCURATE));
    } else {
      assertFalse(table.getParameters().containsKey(StatsSetupConst.COLUMN_STATS_ACCURATE));
    }

    assertTrue(formattedOutput.contains("numPartitions"));
    assertTrue(formattedOutput.contains("250"));
  }

  private String executeDescribeFormatted(Path tempDir, Table table, String columnPath,
      List<PartitionWithoutSD> parts,
      ArgumentCaptor<GetPartitionsRequest> requestCaptor) throws Exception {
    Path outputFile = tempDir.resolve("desc_formatted_out.txt");
    HiveConf conf = new HiveConf();

    try (MockedStatic<SessionState> sessionState = mockStatic(SessionState.class)) {
      SessionState mockSessionState = mock(SessionState.class);
      sessionState.when(SessionState::get).thenReturn(mockSessionState);
      sessionState.when(SessionState::getSessionConf).thenReturn(conf);
      sessionState.when(SessionState::getPerfLogger).thenReturn(mock(PerfLogger.class));
      when(mockSessionState.getConf()).thenReturn(conf);

      Hive db = Hive.getWithoutRegisterFns(conf);
      IMetaStoreClient mockMsc = mock(IMetaStoreClient.class);
      db.setMSC(mockMsc);

      List<String> partNames = parts.stream()
          .map(p -> "ds=" + p.getValues().getFirst())
          .toList();
      when(mockMsc.getTable(any(GetTableRequest.class))).thenReturn(table.getTTable());
      when(mockMsc.listPartitionNames(anyString(), anyString(), anyShort())).thenReturn(partNames);

      PartitionSpec spec = new PartitionSpec();
      spec.setCatName("hive");
      spec.setDbName("testdb");
      spec.setTableName("testtable");
      spec.setSharedSDPartitionSpec(new PartitionSpecWithSharedSD(parts, new StorageDescriptor()));

      when(mockMsc.getPartitionsWithSpecs(any(GetPartitionsRequest.class)))
          .thenReturn(new GetPartitionsResponse(List.of(spec)));
      when(mockMsc.getAllTableConstraints(any())).thenReturn(new SQLAllTableConstraints());

      DDLOperationContext mockContext = mock(DDLOperationContext.class);
      when(mockContext.getConf()).thenReturn(conf);
      when(mockContext.getDb()).thenReturn(db);

      DescTableDesc desc = new DescTableDesc(new org.apache.hadoop.fs.Path(outputFile.toUri()),
          new TableName("hive", "testdb", "testtable"), null, columnPath, false, true);
      new DescTableOperation(mockContext, desc).execute();

      verify(mockMsc, times(1)).getTable(any(GetTableRequest.class));
      verify(mockMsc, atLeastOnce()).getPartitionsWithSpecs(requestCaptor.capture());
      verify(mockMsc, never()).getPartitionsByNames(any());
      return Files.readString(outputFile, StandardCharsets.UTF_8);
    } finally {
      Hive.closeCurrent();
    }
  }

  private static Table createPartitionedTable(Path tempDir, String partColType) throws Exception {
    return new Table(
        new TableBuilder()
            .setCatName("hive")
            .setDbName("testdb")
            .setTableName("testtable")
            .setOwner("testuser")
            .addCol("id", "int")
            .addPartCol("ds", partColType)
            .setLocation(tempDir.resolve("warehouse/testtable").toUri().toString())
            .build(new HiveConf()));
  }

  private static PartitionWithoutSD partitionWithoutSd(String value, Map<String, String> params) {
    PartitionWithoutSD part = new PartitionWithoutSD();
    part.setValues(List.of(value));
    part.setParameters(params);
    return part;
  }

  private static Map<String, String> createBasicStatsParams(
      String numFiles, String numRows, String rawDataSize, String totalSize) {
    return Map.of(
        StatsSetupConst.COLUMN_STATS_ACCURATE, "{\"BASIC_STATS\":\"true\"}",
        StatsSetupConst.NUM_FILES, numFiles,
        StatsSetupConst.ROW_COUNT, numRows,
        StatsSetupConst.RAW_DATA_SIZE, rawDataSize,
        StatsSetupConst.TOTAL_SIZE, totalSize);
  }
}
