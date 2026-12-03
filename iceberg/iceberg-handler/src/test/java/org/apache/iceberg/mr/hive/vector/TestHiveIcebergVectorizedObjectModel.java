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

package org.apache.iceberg.mr.hive.vector;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.serde2.ColumnProjectionUtils;
import org.apache.hadoop.mapred.TaskAttemptID;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.DataTestBase;
import org.apache.iceberg.data.DataTestHelpers;
import org.apache.iceberg.data.GenericAppenderHelper;
import org.apache.iceberg.data.RandomGenericData;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.mr.Catalogs;
import org.apache.iceberg.mr.InputFormatConfig;
import org.apache.iceberg.mr.mapred.MapredIcebergInputFormat.CompatibilityTaskAttemptContextImpl;
import org.apache.iceberg.mr.mapreduce.IcebergInputFormat;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

import static org.apache.iceberg.mr.hive.vector.TestHiveIcebergVectorization.prepareMockJob;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Runs Iceberg's {@link DataTestBase} type matrix through Hive's vectorized Parquet read path: Iceberg-written
 * Parquet is read into {@link HiveBatchContext} batches, and each row is converted back with
 * {@link HiveValueConverter}.
 */
public class TestHiveIcebergVectorizedObjectModel extends DataTestBase {
  private static final int NUM_RECORDS = 100;

  @Override
  protected boolean supportsGeospatial() {
    return true;
  }

  @Override
  protected void writeAndValidate(Schema schema) throws IOException {
    writeAndValidate(schema, RandomGenericData.generate(schema, NUM_RECORDS, 0L));
  }

  @Override
  protected void writeAndValidate(Schema schema, List<Record> expected) throws IOException {
    assumeThat(TypeUtil.find(schema, type -> type.typeId() == Type.TypeID.GEOGRAPHY))
        .as("Hive does not support GEOGRAPHY")
        .isNull();
    assumeThat(TypeUtil.find(schema, type -> type.isListType() || type.isMapType()))
        .as("HiveValueConverter does not convert the Hive writables nested in lists and maps")
        .isNull();
    assumeThat(TypeUtil.find(schema, type -> type.equals(Types.TimestampType.withZone())))
        .as("Hive does not vectorize timestamp with local time zone")
        .isNull();
    assumeThat(TypeUtil.find(schema, type -> type.typeId() == Type.TypeID.TIME))
        .as("HiveValueConverter does not support TIME")
        .isNull();
    assumeThat(TypeUtil.find(schema, type -> type.typeId() == Type.TypeID.DECIMAL))
        .as("HiveDecimal drops trailing zeros, so the converted scale differs")
        .isNull();

    String location = temp.resolve("table").toString();
    Configuration conf;
    try {
      conf = prepareMockJob(schema, new Path(location));
    } catch (HiveException e) {
      throw new IOException(e);
    }
    conf.set(CatalogUtil.ICEBERG_CATALOG_TYPE, Catalogs.LOCATION);
    ColumnProjectionUtils.appendReadColumns(conf,
        IntStream.range(0, schema.columns().size()).boxed().collect(Collectors.toList()),
        schema.columns().stream().map(Types.NestedField::name).collect(Collectors.toList()),
        Collections.emptyList(), false);

    Table table = new HadoopTables(conf).create(schema, PartitionSpec.unpartitioned(),
        ImmutableMap.of(
            TableProperties.FORMAT_VERSION, "3",
            TableProperties.DEFAULT_FILE_FORMAT, FileFormat.PARQUET.name()),
        location);
    new GenericAppenderHelper(table, FileFormat.PARQUET, temp).appendToTable(expected);

    InputFormatConfig.ConfigBuilder builder =
        new InputFormatConfig.ConfigBuilder(conf).readFrom(location).useHiveRows();
    DataTestHelpers.assertEquals(schema.asStruct(), expected, readVectorized(builder.conf(), schema));
  }

  private static List<Record> readVectorized(Configuration conf, Schema schema) throws IOException {
    List<Record> records = Lists.newArrayList();
    TaskAttemptContext context = new CompatibilityTaskAttemptContextImpl(conf, new TaskAttemptID(), null);
    IcebergInputFormat<HiveBatchContext> inputFormat = new IcebergInputFormat<>();
    try {
      for (InputSplit split : inputFormat.getSplits(context)) {
        try (RecordReader<Void, HiveBatchContext> reader = inputFormat.createRecordReader(split, context)) {
          reader.initialize(split, context);
          while (reader.nextKeyValue()) {
            addRows(reader.getCurrentValue(), schema, records);
          }
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
    return records;
  }

  private static void addRows(HiveBatchContext batch, Schema schema, List<Record> records) throws IOException {
    try (CloseableIterator<HiveRow> rows = batch.rowIterator()) {
      while (rows.hasNext()) {
        records.add(HiveValueConverter.convert(schema, rows.next()));
      }
    }
  }
}
