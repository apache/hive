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
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.type.Date;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.common.type.Timestamp;
import org.apache.hadoop.hive.llap.LlapHiveUtils;
import org.apache.hadoop.hive.ql.exec.vector.VectorExtractRow;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.serde2.ColumnProjectionUtils;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorUtils;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoUtils;
import org.apache.hadoop.mapred.JobConf;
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
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.RandomGenericData;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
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
 * Parquet is read into {@link HiveBatchContext} batches, and each row is converted back to an Iceberg record.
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
        .as("The row conversion does not convert the Hive writables nested in lists and maps")
        .isNull();
    assumeThat(TypeUtil.find(schema, type -> type.equals(Types.TimestampType.withZone())))
        .as("Hive does not vectorize timestamp with local time zone")
        .isNull();
    assumeThat(TypeUtil.find(schema, type -> type.typeId() == Type.TypeID.TIME))
        .as("Hive does not vectorize TIME")
        .isNull();
    assumeThat(TypeUtil.find(schema, type -> type.typeId() == Type.TypeID.DECIMAL))
        .as("HiveDecimal drops trailing zeros, so the converted scale differs")
        .isNull();

    String location = temp.resolve("table").toString();
    JobConf conf;
    try {
      conf = prepareMockJob(schema, new Path(location));
    } catch (HiveException e) {
      throw new IOException(e);
    }
    TypeInfo[] rowTypeInfos = LlapHiveUtils.findMapWork(conf).getVectorizedRowBatchCtx().getRowColumnTypeInfos();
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
    DataTestHelpers.assertEquals(schema.asStruct(), expected, readVectorized(builder.conf(), schema, rowTypeInfos));
  }

  private static List<Record> readVectorized(Configuration conf, Schema schema, TypeInfo[] rowTypeInfos)
      throws IOException {
    List<Record> records = Lists.newArrayList();
    TaskAttemptContext context = new CompatibilityTaskAttemptContextImpl(conf, new TaskAttemptID(), null);
    IcebergInputFormat<HiveBatchContext> inputFormat = new IcebergInputFormat<>();
    try {
      for (InputSplit split : inputFormat.getSplits(context)) {
        try (RecordReader<Void, HiveBatchContext> reader = inputFormat.createRecordReader(split, context)) {
          reader.initialize(split, context);
          while (reader.nextKeyValue()) {
            addRows(reader.getCurrentValue().getBatch(), schema, rowTypeInfos, records);
          }
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    } catch (HiveException e) {
      throw new IOException(e);
    }
    return records;
  }

  private static void addRows(VectorizedRowBatch batch, Schema schema, TypeInfo[] rowTypeInfos,
      List<Record> records) throws HiveException {
    VectorExtractRow extractRow = new VectorExtractRow();
    extractRow.init(rowTypeInfos);
    ObjectInspector[] writableOIs = Arrays.stream(rowTypeInfos)
        .map(TypeInfoUtils::getStandardWritableObjectInspectorFromTypeInfo)
        .toArray(ObjectInspector[]::new);
    Object[] writables = new Object[rowTypeInfos.length];
    for (int i = 0; i < batch.size; i++) {
      int batchIndex = batch.isSelectedInUse() ? batch.selected[i] : i;
      extractRow.extractRow(batch, batchIndex, writables);
      List<Object> row = Lists.newArrayList();
      for (int column = 0; column < schema.columns().size(); column++) {
        row.add(ObjectInspectorUtils.copyToStandardJavaObject(writables[column], writableOIs[column]));
      }
      records.add((Record) convert(schema.asStruct(), row));
    }
  }

  private static Object convert(Type type, Object value) {
    if (value == null) {
      return null;
    }
    switch (type.typeId()) {
      case STRUCT:
        List<?> fieldValues = (List<?>) value;
        List<Types.NestedField> fields = type.asStructType().fields();
        Record record = GenericRecord.create(type.asStructType());
        for (int i = 0; i < fields.size(); i++) {
          record.set(i, convert(fields.get(i).type(), fieldValues.get(i)));
        }
        return record;
      case DATE:
        Date date = (Date) value;
        return LocalDate.of(date.getYear(), date.getMonth(), date.getDay());
      case TIMESTAMP:
        // Hive's internal timestamp representation is in UTC
        return LocalDateTime.ofInstant(((Timestamp) value).toSqlTimestamp().toInstant(), ZoneId.of("UTC"));
      case BINARY:
      case GEOMETRY:
        return ByteBuffer.wrap((byte[]) value);
      case FIXED:
        return value;
      case DECIMAL:
        BigDecimal decimal = ((HiveDecimal) value).bigDecimalValue();
        return decimal.longValue() == 0 ? decimal.setScale(((Types.DecimalType) type).scale()) : decimal;
      case INTEGER:
      case BOOLEAN:
      case LONG:
      case FLOAT:
      case DOUBLE:
      case STRING:
        return value;
      case UNKNOWN:
        return null;
      default:
        throw new UnsupportedOperationException("Not a supported type: " + type);
    }
  }
}
