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

package org.apache.iceberg.mr.hive.writer;

import java.io.File;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.ParameterizedTestExtension;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestMetrics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Runs Iceberg's {@link TestMetrics} suite against Parquet files written through Hive's
 * {@link HiveFileWriterFactory}, so the file metrics (including geometry bounds) are those Hive produces.
 */
@ExtendWith(ParameterizedTestExtension.class)
public class TestHiveIcebergParquetMetrics extends TestMetrics {
  private static final Map<String, String> SMALL_ROW_GROUP_CONFIG =
      ImmutableMap.of(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "1600");

  @Override
  public FileFormat fileFormat() {
    return FileFormat.PARQUET;
  }

  @Override
  protected OutputFile createOutputFile() throws IOException {
    File folder = java.nio.file.Files.createTempDirectory(temp, "parquet").toFile();
    return Files.localOutput(new File(folder, FileFormat.PARQUET.addExtension(UUID.randomUUID().toString())));
  }

  @Override
  public Metrics getMetrics(Schema schema, Record... records) throws IOException {
    return getMetrics(schema, MetricsConfig.getDefault(), records);
  }

  @Override
  public Metrics getMetrics(Schema schema, MetricsConfig metricsConfig, Record... records) throws IOException {
    return write(schema, createOutputFile(), ImmutableMap.of(), metricsConfig, records);
  }

  @Override
  protected Metrics getMetricsForRecordsWithSmallRowGroups(Schema schema, OutputFile outputFile, Record... records)
      throws IOException {
    return write(schema, outputFile, SMALL_ROW_GROUP_CONFIG, MetricsConfig.getDefault(), records);
  }

  @Override
  public int splitCount(InputFile inputFile) throws IOException {
    try (ParquetFileReader reader =
        ParquetFileReader.open(HadoopInputFile.fromPath(new Path(inputFile.location()), new Configuration()))) {
      return reader.getRowGroups().size();
    }
  }

  @Override
  public boolean supportsSmallRowGroups() {
    return true;
  }

  private Metrics write(Schema schema, OutputFile outputFile, Map<String, String> writeProperties,
      MetricsConfig metricsConfig, Record... records) throws IOException {
    Table table = createTable(schema, writeProperties, metricsConfig);
    HiveFileWriterFactory writerFactory = HiveFileWriterFactory.builderFor(table)
        .dataFileFormat(FileFormat.PARQUET)
        .dataSchema(schema)
        .deleteFileFormat(FileFormat.PARQUET)
        .build();

    DataWriter<Record> writer = writerFactory.newDataWriter(
        EncryptedFiles.plainAsEncryptedOutput(outputFile), PartitionSpec.unpartitioned(), null);
    try (DataWriter<Record> closeable = writer) {
      for (Record record : records) {
        closeable.write(record);
      }
    }

    DataFile file = writer.toDataFile();
    Map<Integer, Type> originalTypes = Maps.transformValues(
        TypeUtil.indexById(schema.asStruct()), Types.NestedField::type);
    return new Metrics(file.recordCount(), file.columnSizes(), file.valueCounts(), file.nullValueCounts(),
        file.nanValueCounts(), file.lowerBounds(), file.upperBounds(), file.avgValueSizes(), originalTypes);
  }

  /**
   * Hive's writer takes its metrics config from the table, so the requested config is expressed as an explicit
   * metrics mode per column.
   */
  private Table createTable(Schema schema, Map<String, String> writeProperties, MetricsConfig metricsConfig)
      throws IOException {
    Map<String, String> properties = Maps.newHashMap(writeProperties);
    properties.put(TableProperties.FORMAT_VERSION, "3");
    properties.put(TableProperties.DEFAULT_FILE_FORMAT, FileFormat.PARQUET.name());
    for (Integer fieldId : TypeUtil.indexById(schema.asStruct()).keySet()) {
      String column = schema.findColumnName(fieldId);
      properties.put(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + column,
          metricsConfig.columnMode(column).toString());
    }

    String location = java.nio.file.Files.createTempDirectory(temp, "table").toString();
    return new HadoopTables(new Configuration()).create(schema, PartitionSpec.unpartitioned(), properties, location);
  }
}
