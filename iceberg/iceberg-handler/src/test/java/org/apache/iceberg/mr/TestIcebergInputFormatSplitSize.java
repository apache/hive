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

package org.apache.iceberg.mr;

import java.io.File;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.hive.ql.plan.PartitionDesc;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.TaskAttemptID;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SerializableTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.mr.hive.HiveIcebergInputFormat;
import org.apache.iceberg.mr.mapreduce.IcebergInputFormat;
import org.apache.iceberg.mr.mapreduce.IcebergSplit;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The split size of a scan whose splits Tez groups into tasks, over data files without split offsets (as files that
 * were not written by Iceberg have), which Iceberg cuts into splits of the split size.
 */
public class TestIcebergInputFormatSplitSize {

  private static final long MIB = 1024L * 1024;
  private static final long TEZ_MAX = 256 * MIB;
  private static final Schema SCHEMA = new Schema(required(1, "id", Types.LongType.get()));

  @Rule
  public TemporaryFolder temp = new TemporaryFolder();

  private JobConf conf;
  private Table table;

  @Before
  public void before() throws Exception {
    conf = new JobConf();
    conf.set(CatalogUtil.ICEBERG_CATALOG_TYPE, Catalogs.LOCATION);
    File location = temp.newFolder();
    table = new HadoopTables(conf).create(SCHEMA, PartitionSpec.unpartitioned(), location.toString());
    conf.set(InputFormatConfig.TABLE_LOCATION, location.toString());
    conf.setLong("tez.grouping.max-size", TEZ_MAX);
  }

  private void addFiles(int count, long size) {
    AppendFiles append = table.newAppend();
    for (int i = 0; i < count; i++) {
      append.appendFile(DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath(table.location() + "/data/" + UUID.randomUUID() + ".parquet")
          .withFormat(FileFormat.PARQUET)
          .withFileSizeInBytes(size)
          .withRecordCount(1)
          .build());
    }
    append.commit();
  }

  private List<InputSplit> splits(int parallelism) {
    return splits(table, parallelism);
  }

  private List<InputSplit> splits(Table scanned, int parallelism) {
    // a conf per scan holding the table serialized, as Hive's storage handler passes it to each query
    JobConf job = new JobConf(conf);
    job.set(InputFormatConfig.TABLE_IDENTIFIER, scanned.name());
    job.set(InputFormatConfig.SERIALIZED_TABLE_PREFIX + scanned.name(),
        SerializationUtil.serializeToBase64(SerializableTable.copyOf(scanned)));
    job.setInt(InputFormatConfig.SPLIT_PARALLELISM, parallelism);
    return new IcebergInputFormat<>().getSplits(new TaskAttemptContextImpl(job, new TaskAttemptID()));
  }

  private static long splitSize(List<InputSplit> splits) {
    return splits.stream()
        .flatMap(split -> ((IcebergSplit) split).taskGroup().tasks().stream())
        .mapToLong(FileScanTask::length)
        .max().orElseThrow();
  }

  @Test
  public void testTheTaskSizeWhenTheScanFillsItsSlots() {
    addFiles(4, 1024 * MIB);
    List<InputSplit> splits = splits(4);
    assertThat(splitSize(splits)).isEqualTo(TEZ_MAX);
    assertThat(splits).hasSize(16);
  }

  @Test
  public void testShrunkUntilTheScanFillsItsSlots() {
    addFiles(4, 1024 * MIB);
    assertThat(splitSize(splits(20))).isEqualTo(4096 * MIB / 20);
  }

  @Test
  public void testNeverSmallerThanTheScanSplitSize() {
    addFiles(4, 1024 * MIB);
    List<InputSplit> splits = splits(64);
    assertThat(splitSize(splits)).isEqualTo(TableProperties.SPLIT_SIZE_DEFAULT);
    assertThat(splits).hasSize(32);
  }

  @Test
  public void testUnchangedWhenTezDoesNotGroupTheSplits() {
    addFiles(4, 1024 * MIB);
    List<InputSplit> splits = splits(0);
    assertThat(splitSize(splits)).isEqualTo(TableProperties.SPLIT_SIZE_DEFAULT);
    assertThat(splits).hasSize(32);
  }

  @Test
  public void testTezDefaultTaskSize() {
    conf.unset("tez.grouping.max-size");
    addFiles(4, 1024 * MIB);
    List<InputSplit> splits = splits(4);
    assertThat(splitSize(splits)).isEqualTo(1024 * MIB);
    assertThat(splits).hasSize(4);
  }

  @Test
  public void testConfiguredSplitSize() {
    addFiles(4, 1024 * MIB);
    conf.setLong(InputFormatConfig.SPLIT_SIZE, 64 * MIB);
    assertThat(splitSize(splits(4))).isEqualTo(64 * MIB);

    conf.unset(InputFormatConfig.SPLIT_SIZE);
    table.updateProperties().set(TableProperties.SPLIT_SIZE, String.valueOf(64 * MIB)).commit();
    assertThat(splitSize(splits(4))).isEqualTo(64 * MIB);
  }

  @Test
  public void testAdaptiveSizeDisabled() {
    addFiles(4, 1024 * MIB);
    conf.setBoolean(InputFormatConfig.ADAPTIVE_SPLIT_SIZE_ENABLED, false);
    assertThat(splitSize(splits(4))).isEqualTo(TableProperties.SPLIT_SIZE_DEFAULT);

    conf.unset(InputFormatConfig.ADAPTIVE_SPLIT_SIZE_ENABLED);
    table.updateProperties().set(TableProperties.ADAPTIVE_SPLIT_SIZE_ENABLED, "false").commit();
    assertThat(splitSize(splits(4))).isEqualTo(TableProperties.SPLIT_SIZE_DEFAULT);

    // the session setting overrides the table's
    conf.setBoolean(InputFormatConfig.ADAPTIVE_SPLIT_SIZE_ENABLED, true);
    assertThat(splitSize(splits(4))).isEqualTo(TEZ_MAX);
  }

  @Test
  public void testMetadataTableKeepsItsSplitSize() {
    table.updateProperties().set(TableProperties.METADATA_SPLIT_SIZE, "1024").commit();
    for (int i = 0; i < 3; i++) {
      addFiles(1, MIB);
    }
    Table files = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.FILES);
    // one split per manifest at the 1 KiB metadata split size; an adapted size would put all three into one split
    assertThat(splits(files, 4)).hasSize(3);
  }

  @Test
  public void testFilesAreNotCombinedUnderCacheAffinity() {
    addFiles(8, 100 * MIB);
    // without cache affinity two 100 MiB files share a 256 MiB split
    assertThat(splits(1)).hasSize(4);

    MapWork mapWork = new MapWork();
    PartitionDesc partitionDesc = new PartitionDesc();
    partitionDesc.setInputFileFormatClass(HiveIcebergInputFormat.class);
    mapWork.addPathToPartitionInfo(new Path("/tmp"), partitionDesc);
    HiveConf.setVar(conf, HiveConf.ConfVars.LLAP_IO_ENABLED, "true");
    HiveConf.setBoolVar(conf, HiveConf.ConfVars.LLAP_IO_NONVECTOR_WRAPPER_ENABLED, true);
    mapWork.setVectorMode(true);
    mapWork.deriveLlap(conf, false);
    assertThat(mapWork.getCacheAffinity()).isTrue();
    HiveConf.setVar(conf, HiveConf.ConfVars.PLAN, "//tmp");
    Utilities.setMapWork(conf, mapWork);
    try {
      assertThat(splits(1)).hasSize(8);
    } finally {
      Utilities.clearWorkMap(conf);
    }
  }
}
