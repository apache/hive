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

package org.apache.iceberg.mr.hive;

import java.io.IOException;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.Context.Operation;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorUtils;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorUtils.ObjectInspectorCopyOption;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.TaskAttemptID;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskType;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.DataTestBase;
import org.apache.iceberg.data.DataTestHelpers;
import org.apache.iceberg.data.GenericAppenderHelper;
import org.apache.iceberg.data.IcebergGenerics2;
import org.apache.iceberg.data.RandomGenericData;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.mr.Catalogs;
import org.apache.iceberg.mr.InputFormatConfig;
import org.apache.iceberg.mr.hive.serde.objectinspector.IcebergObjectInspector;
import org.apache.iceberg.mr.hive.writer.HiveIcebergWriter;
import org.apache.iceberg.mr.hive.writer.WriterBuilder;
import org.apache.iceberg.mr.mapred.Container;
import org.apache.iceberg.mr.mapreduce.IcebergInputFormat;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;

import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Runs Iceberg's {@link DataTestBase} type matrix through Hive's row-mode object model: Iceberg-written Parquet is
 * read with {@link IcebergInputFormat}, inspected with {@link IcebergObjectInspector}, copied into Hive writables and
 * converted back with {@link Deserializer}, then written with Hive's record writer and read back with Iceberg.
 */
public class TestHiveIcebergObjectModel extends DataTestBase {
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
    assumeHiveSupports(schema);
    Configuration conf = new Configuration();

    Table source = createTable(conf, schema, "source");
    new GenericAppenderHelper(source, FileFormat.PARQUET, temp).appendToTable(expected);

    // Hive returns timestamptz values in the local zone, so compare only after the round trip through Iceberg
    List<Record> hiveRecords = readThroughHiveObjectInspectors(conf, source, schema);

    Table target = createTable(conf, schema, "target");
    writeWithHiveWriter(target, hiveRecords);
    try (CloseableIterable<Record> reader = IcebergGenerics2.read(target).build()) {
      DataTestHelpers.assertEquals(schema.asStruct(), expected, Lists.newArrayList(reader));
    }
  }

  private static void assumeHiveSupports(Schema schema) {
    assumeThat(contains(schema, Type.TypeID.GEOGRAPHY)).as("Hive does not support GEOGRAPHY").isFalse();
  }

  static boolean contains(Schema schema, Type.TypeID typeId) {
    return TypeUtil.find(schema, type -> type.typeId() == typeId) != null;
  }

  private Table createTable(Configuration conf, Schema schema, String name) {
    return new HadoopTables(conf).create(schema, PartitionSpec.unpartitioned(),
        ImmutableMap.of(
            TableProperties.FORMAT_VERSION, "3",
            TableProperties.DEFAULT_FILE_FORMAT, FileFormat.PARQUET.name()),
        temp.resolve(name).toString());
  }

  private static List<Record> readThroughHiveObjectInspectors(Configuration conf, Table table, Schema schema)
      throws IOException {
    Configuration readConf = new Configuration(conf);
    readConf.set(CatalogUtil.ICEBERG_CATALOG_TYPE, Catalogs.LOCATION);
    new InputFormatConfig.ConfigBuilder(readConf).readFrom(table.location());

    StructObjectInspector icebergInspector = (StructObjectInspector) IcebergObjectInspector.create(schema);
    StructObjectInspector writableInspector = (StructObjectInspector)
        ObjectInspectorUtils.getStandardObjectInspector(icebergInspector, ObjectInspectorCopyOption.WRITABLE);
    Deserializer deserializer = new Deserializer.Builder()
        .schema(schema)
        .writerInspector(icebergInspector)
        .sourceInspector(writableInspector)
        .build();

    List<Record> records = Lists.newArrayList();
    TaskAttemptContext context = new TaskAttemptContextImpl(readConf, new TaskAttemptID());
    IcebergInputFormat<Record> inputFormat = new IcebergInputFormat<>();
    try {
      for (InputSplit split : inputFormat.getSplits(context)) {
        try (RecordReader<Void, Record> reader = inputFormat.createRecordReader(split, context)) {
          reader.initialize(split, context);
          while (reader.nextKeyValue()) {
            Object hiveRow = ObjectInspectorUtils.copyToStandardObject(
                reader.getCurrentValue(), icebergInspector, ObjectInspectorCopyOption.WRITABLE);
            records.add(deserializer.deserialize(hiveRow));
          }
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
    return records;
  }

  private static void writeWithHiveWriter(Table table, List<Record> records) throws IOException {
    JobConf jobConf = new JobConf();
    jobConf.set(Catalogs.NAME, "dummy");
    TaskAttemptID attemptID = new TaskAttemptID("test", 0, TaskType.MAP, 0, 0);
    HiveIcebergWriter writer = WriterBuilder.builderFor(table, jobConf)
        .attemptID(attemptID)
        .queryId("Q_ID")
        .operation(Operation.OTHER)
        .build();

    Container<Record> container = new Container<>();
    try {
      for (Record record : records) {
        container.set(record);
        writer.write(container);
      }
    } finally {
      writer.close(false);
    }

    AppendFiles append = table.newAppend();
    writer.files().dataFiles().forEach(append::appendFile);
    append.commit();
  }
}
