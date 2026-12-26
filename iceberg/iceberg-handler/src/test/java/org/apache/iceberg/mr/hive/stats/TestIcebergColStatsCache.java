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

package org.apache.iceberg.mr.hive.stats;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.LongColumnStatsData;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinCompressionCodec;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.types.Types;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** The statistics read from a Puffin file are kept across reads, and every read still gets its own copy. */
public class TestIcebergColStatsCache {

  private static final Schema SCHEMA = new Schema(
      Types.NestedField.optional(1, "c0", Types.LongType.get()),
      Types.NestedField.optional(2, "c1", Types.LongType.get()),
      Types.NestedField.optional(3, "c2", Types.LongType.get()));
  private static final List<String> PARTITIONS = List.of("p=0", "p=1", "p=2");

  @Rule
  public TemporaryFolder temp = new TemporaryFolder();

  private final AtomicInteger opens = new AtomicInteger();
  private final HiveConf conf = new HiveConf();
  private FileIO io;

  @Before
  public void before() {
    IcebergColStatsCache.reset();
    conf.setBoolVar(HiveConf.ConfVars.HIVE_ICEBERG_STATS_CACHE_ENABLED, true);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_SERVER2_ENABLE_DOAS, false);
    io = countingIO(new HadoopFileIO(conf));
  }

  @Test
  public void tableEntriesAreReadOnce() throws Exception {
    Table table = table(SCHEMA);
    StatisticsFile file = write("a");

    List<ColumnStatisticsObj> first = IcebergColStatsCache.tableEntries(table, file, List.of("c0", "c1"), true, conf);
    int afterFirst = opens.get();
    List<ColumnStatisticsObj> second = IcebergColStatsCache.tableEntries(table, file, List.of("c0", "c1"), true, conf);
    Assert.assertEquals("a hit opens nothing", afterFirst, opens.get());

    Assert.assertEquals(IcebergColStatsReader.readOrThrow(table, file, List.of("c0", "c1"), true), first);
    Assert.assertEquals(first, second);
  }

  @Test
  public void aFieldTheFileLacksIsRememberedToo() throws Exception {
    Table table = table(SCHEMA);
    StatisticsFile file = write("a");

    // c2 has no entry in the file
    Assert.assertEquals(1, IcebergColStatsCache.tableEntries(table, file, List.of("c0", "c2"), true, conf).size());
    int afterFirst = opens.get();
    Assert.assertEquals(1, IcebergColStatsCache.tableEntries(table, file, List.of("c0", "c2"), true, conf).size());
    Assert.assertEquals(afterFirst, opens.get());
  }

  @Test
  public void aHitTakesTheNameTheFieldHasNow() throws Exception {
    StatisticsFile file = write("a");
    IcebergColStatsCache.tableEntries(table(SCHEMA), file, List.of("c0"), true, conf);

    Schema renamed = new Schema(
        Types.NestedField.optional(1, "renamed", Types.LongType.get()),
        Types.NestedField.optional(2, "c1", Types.LongType.get()),
        Types.NestedField.optional(3, "c2", Types.LongType.get()));
    int afterFirst = opens.get();
    List<ColumnStatisticsObj> hit = IcebergColStatsCache.tableEntries(table(renamed), file, List.of("renamed"), true,
        conf);

    Assert.assertEquals(afterFirst, opens.get());
    Assert.assertEquals("renamed", hit.getFirst().getColName());
    Assert.assertEquals(0, hit.getFirst().getStatsData().getLongStats().getLowValue());
  }

  @Test
  public void entriesWithAndWithoutVectorsAreKeptApart() throws Exception {
    Table table = table(SCHEMA);
    StatisticsFile file = write("a");

    List<ColumnStatisticsObj> with = IcebergColStatsCache.tableEntries(table, file, List.of("c0"), true, conf);
    List<ColumnStatisticsObj> without = IcebergColStatsCache.tableEntries(table, file, List.of("c0"), false, conf);

    Assert.assertNotNull(with.getFirst().getStatsData().getLongStats().getBitVectors());
    Assert.assertNull(without.getFirst().getStatsData().getLongStats().getBitVectors());
  }

  @Test
  public void aChangedResultLeavesTheCacheAlone() throws Exception {
    Table table = table(SCHEMA);
    StatisticsFile file = write("a");

    ColumnStatisticsObj got = IcebergColStatsCache.tableEntries(table, file, List.of("c0"), true, conf).getFirst();
    got.setColName("changed");
    got.getStatsData().getLongStats().setLowValue(-100);

    ColumnStatisticsObj again = IcebergColStatsCache.tableEntries(table, file, List.of("c0"), true, conf).getFirst();
    Assert.assertEquals("c0", again.getColName());
    Assert.assertEquals(0, again.getStatsData().getLongStats().getLowValue());
  }

  @Test
  public void aNewFileIsReadAgain() throws Exception {
    Table table = table(SCHEMA);
    IcebergColStatsCache.tableEntries(table, write("a"), List.of("c0"), true, conf);
    int afterFirst = opens.get();

    IcebergColStatsCache.tableEntries(table, write("b"), List.of("c0"), true, conf);
    Assert.assertTrue("another gather wrote another file", opens.get() > afterFirst);
  }

  @Test
  public void onlyThePartitionsNotKeptAreRead() throws Exception {
    Table table = table(SCHEMA);
    StatisticsFile file = write("a");
    Set<String> columns = Set.of("c0", "c1");

    Map<String, List<ColumnStatisticsObj>> one =
        IcebergColStatsReader.readPart(table, file, "p=1"::equals, columns, conf);
    Map<String, List<ColumnStatisticsObj>> all = IcebergColStatsReader.readPart(table, file, null, columns, conf);
    int afterAll = opens.get();
    Map<String, List<ColumnStatisticsObj>> again = IcebergColStatsReader.readPart(table, file, null, columns, conf);
    Assert.assertEquals("every partition kept: the file is not opened", afterAll, opens.get());

    Map<String, List<ColumnStatisticsObj>> uncached = IcebergColStatsReader.readPart(table, file, null, columns, true);
    Assert.assertEquals(Set.of("p=1"), one.keySet());
    Assert.assertEquals(uncached, all);
    Assert.assertEquals(List.copyOf(uncached.keySet()), List.copyOf(all.keySet()));
    Assert.assertEquals(all, again);
  }

  @Test
  public void disabledReadsEveryTime() throws Exception {
    conf.setBoolVar(HiveConf.ConfVars.HIVE_ICEBERG_STATS_CACHE_ENABLED, false);
    Table table = table(SCHEMA);
    StatisticsFile file = write("a");

    IcebergColStatsReader.readPart(table, file, null, Set.of("c0"), conf);
    int afterFirst = opens.get();
    IcebergColStatsReader.readPart(table, file, null, Set.of("c0"), conf);
    Assert.assertTrue(opens.get() > afterFirst);
  }

  private Table table(Schema schema) {
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(schema);
    when(table.io()).thenReturn(io);
    return table;
  }

  /** A file with table-level entries of c0 and c1, and partition entries of c0 and c1 for each partition. */
  private StatisticsFile write(String name) throws Exception {
    String path = new File(temp.getRoot(), name + ".puffin").toURI().toString();
    long fileSize;
    long footerSize;
    try (PuffinWriter writer = Puffin.write(io.newOutputFile(path)).createdBy("test").build()) {
      for (int fieldId = 1; fieldId <= 2; fieldId++) {
        writer.add(new Blob(IcebergColStatsWriter.HIVE_COL_STATS_BLOB_V1, List.of(fieldId), 1L, 1L,
            ByteBuffer.wrap(IcebergColStatsCodec.encodeEntry(entry("c" + (fieldId - 1), fieldId - 1))),
            PuffinCompressionCodec.NONE, Map.of()));
      }
      for (int p = 0; p < PARTITIONS.size(); p++) {
        writer.add(new Blob(IcebergColStatsWriter.HIVE_PART_COL_STATS_BLOB_V1, List.of(1, 2), 1L, 1L,
            IcebergColStatsCodec.encodePartBlob(List.of(entry("c0", 10 * p), entry("c1", 10 * p + 1)), List.of(1, 2)),
            PuffinCompressionCodec.NONE, Map.of(IcebergColStatsWriter.PARTITION_PROP, PARTITIONS.get(p))));
      }
      writer.finish();
      fileSize = writer.fileSize();
      footerSize = writer.footerSize();
    }
    return new GenericStatisticsFile(1L, path, fileSize, footerSize, List.of());
  }

  private static ColumnStatisticsObj entry(String name, long low) {
    LongColumnStatsData stats = new LongColumnStatsData(0, 3);
    stats.setLowValue(low);
    stats.setHighValue(low + 5);
    stats.setBitVectors(new byte[] {1, 2, 3});
    return new ColumnStatisticsObj(name, "bigint", ColumnStatisticsData.longStats(stats));
  }

  private FileIO countingIO(FileIO delegate) {
    return new FileIO() {
      @Override
      public InputFile newInputFile(String path) {
        opens.incrementAndGet();
        return delegate.newInputFile(path);
      }

      @Override
      public InputFile newInputFile(String path, long length) {
        opens.incrementAndGet();
        return delegate.newInputFile(path, length);
      }

      @Override
      public OutputFile newOutputFile(String path) {
        return delegate.newOutputFile(path);
      }

      @Override
      public void deleteFile(String path) {
        delegate.deleteFile(path);
      }
    };
  }
}
