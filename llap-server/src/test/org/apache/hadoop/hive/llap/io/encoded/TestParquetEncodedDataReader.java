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
package org.apache.hadoop.hive.llap.io.encoded;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import org.apache.commons.lang3.ArrayUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.impl.OpenFileParameters;
import org.apache.hadoop.hive.common.io.Allocator;
import org.apache.hadoop.hive.common.io.Allocator.BufferObjectFactory;
import org.apache.hadoop.hive.common.io.CacheTag;
import org.apache.hadoop.hive.common.io.DataCache;
import org.apache.hadoop.hive.common.io.DataCache.BooleanRef;
import org.apache.hadoop.hive.common.io.DataCache.DiskRangeListFactory;
import org.apache.hadoop.hive.common.io.DiskRange;
import org.apache.hadoop.hive.common.io.FileMetadataCache;
import org.apache.hadoop.hive.common.io.DiskRangeList;
import org.apache.hadoop.hive.common.io.encoded.MemoryBuffer;
import org.apache.hadoop.hive.common.io.encoded.MemoryBufferOrBuffers;
import org.apache.hadoop.hive.common.type.DataTypePhysicalVariation;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.llap.LlapCacheAwareFs;
import org.apache.hadoop.hive.llap.LlapHiveUtils;
import org.apache.hadoop.hive.llap.ParquetCacheLayout;
import org.apache.hadoop.hive.llap.cache.BuddyAllocator;
import org.apache.hadoop.hive.llap.cache.BufferUsageManager;
import org.apache.hadoop.hive.llap.cache.LlapAllocatorBuffer;
import org.apache.hadoop.hive.llap.cache.LlapCacheableBuffer;
import org.apache.hadoop.hive.llap.cache.LlapDataBuffer;
import org.apache.hadoop.hive.llap.cache.LowLevelCache;
import org.apache.hadoop.hive.llap.cache.LowLevelCache.Priority;
import org.apache.hadoop.hive.llap.cache.LowLevelCacheCounters;
import org.apache.hadoop.hive.llap.cache.LowLevelCacheImpl;
import org.apache.hadoop.hive.llap.cache.LowLevelLrfuCachePolicy;
import org.apache.hadoop.hive.llap.cache.TestBuddyAllocatorForceEvict;
import org.apache.hadoop.hive.llap.counters.LlapIOCounters;
import org.apache.hadoop.hive.llap.counters.QueryFragmentCounters;
import org.apache.hadoop.hive.llap.io.api.LlapProxy;
import org.apache.hadoop.hive.llap.io.api.impl.ColumnVectorBatch;
import org.apache.hadoop.hive.llap.io.decode.ColumnVectorProducer.Includes;
import org.apache.hadoop.hive.llap.io.decode.ParquetColumnVectorProducer;
import org.apache.hadoop.hive.llap.io.decode.ParquetEncodedDataConsumer;
import org.apache.hadoop.hive.llap.io.decode.ReadPipeline;
import org.apache.hadoop.hive.llap.io.metadata.MetadataCache;
import org.apache.hadoop.hive.llap.metrics.LlapDaemonCacheMetrics;
import org.apache.hadoop.hive.llap.metrics.LlapDaemonIOMetrics;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.exec.mr.ExecMapper;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.Decimal64ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DecimalColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatchCtx;
import org.apache.hadoop.hive.ql.io.IOConstants;
import org.apache.hadoop.hive.ql.io.LlapCacheOnlyInputFormatInterface;
import org.apache.hadoop.hive.ql.io.SyntheticFileId;
import org.apache.hadoop.hive.ql.io.orc.encoded.CacheChunk;
import org.apache.hadoop.hive.ql.io.orc.encoded.Consumer;
import org.apache.hadoop.hive.ql.io.parquet.read.DataWritableReadSupport;
import org.apache.hadoop.hive.ql.io.parquet.serde.ArrayWritableObjectInspector;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetFooterInputFromCache;
import org.apache.hadoop.hive.ql.io.parquet.vector.VectorizedParquetRecordReader;
import org.apache.hadoop.hive.ql.io.sarg.ConvertAstToSearchArg;
import org.apache.hadoop.hive.ql.io.sarg.PredicateLeaf;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgumentFactory;
import org.apache.hadoop.hive.ql.metadata.VirtualColumn;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.hive.serde2.ColumnProjectionUtils;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.StructTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.InputFormat;
import org.apache.hadoop.mapred.InputSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;
import org.apache.orc.TypeDescription;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.apache.tez.common.counters.TezCounters;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Drives {@link ParquetEncodedDataReader} + {@link ParquetEncodedDataConsumer} over an in-process
 * BuddyAllocator/LowLevelCacheImpl against a real three-row-group Parquet file. The footer goes through
 * the real LLAP footer cache (LlapProxy in cache mode); the data cache is per test.
 *
 * <p>Each test asserts whatever it is about - read ranges, counters, buffer accounting - while
 * {@link #read} checks the rows themselves, against both the Java-computed {@link #expectedRow} and
 * the stock VectorizedParquetRecordReader. So the rows of every successful run are verified two ways
 * even in tests that never mention them, and a new test gets that for free.
 */
public class TestParquetEncodedDataReader {

  private static final String COLUMNS = "id,big,dec,name,ratio,flag";
  private static final String TYPES = "int,bigint,decimal(7,2),string,double,boolean";
  private static final int ROWS_PER_GROUP = 1500;
  private static final int ROW_GROUPS = 3;
  private static final int ROWS = ROWS_PER_GROUP * ROW_GROUPS;
  // Smaller than every column chunk so each chunk spans several cache buffers.

  private static final int MAX_ALLOC = 4096;
  /**
   * hive.llap.io.encode.alloc.size: the size below which {@link ParquetCacheLayout} stops splitting a
   * remainder into smaller power-of-two buffers. Set below {@link #MAX_ALLOC} so a chunk's remainder
   * splits, leaving buffer boundaries that are not multiples of MAX_ALLOC, as on a daemon (256KB floor,
   * 16MB maximum); testFallbackReaderRefillsAHoleOnTheNativeReaderBoundaries needs one. At the 256KB
   * default the layout would cap the floor at 4KB, and each chunk would be 4KB buffers plus one tail.
   */
  private static final int FLOOR = 1024;
  private static final ParquetCacheLayout SMALL_FLOOR_LAYOUT = new ParquetCacheLayout(MAX_ALLOC, 1024);
  /** Padding around a range's bytes when a vectored read returns them inside a bigger buffer. */
  private static final int RANGE_PAD = 29;
  private static final byte RANGE_POISON = (byte) 0xAB;

  private static final MessageType SCHEMA = Types.buildMessage()
      .optional(PrimitiveTypeName.INT32).named("id")
      .optional(PrimitiveTypeName.INT64).named("big")
      .optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(4)
          .as(LogicalTypeAnnotation.decimalType(2, 7)).named("dec")
      .optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("name")
      .optional(PrimitiveTypeName.DOUBLE).named("ratio")
      .optional(PrimitiveTypeName.BOOLEAN).named("flag")
      .named("hive_schema");

  private static final LlapDaemonCacheMetrics CACHE_METRICS =
      LlapDaemonCacheMetrics.create("TestParquetEncodedDataReader-cache", "1");
  private static final LlapDaemonIOMetrics IO_METRICS =
      LlapDaemonIOMetrics.create("TestParquetEncodedDataReader-io", "1", null);

  private static HiveConf daemonConf;
  /** A daemon at a 1Kb floor: its layout, SMALL_FLOOR_LAYOUT, does not cut at the maximum allocation. */
  private static Configuration smallFloor;
  private static java.nio.file.Path tmpDir;
  private static Path file;
  private static long fileLength;
  private static ParquetMetadata footer;

  private LowLevelLrfuCachePolicy policy;
  private BuddyAllocator allocator;
  private LowLevelCacheImpl cache;
  private Ledger ledger;
  /** Hands every job its own plan path, which is the key its MapWork is cached under. */
  private static final AtomicInteger PLAN_ID = new AtomicInteger();

  private boolean failFirstRange;
  /** Whether the plan reads decimals up to precision 18 as DECIMAL_64; the stock reader's batch follows the plan. */
  private static boolean planDecimal64;
  private boolean unslicedBuffers;
  /** Fulfills every vectored range from a buffer positioned {@link #RANGE_PAD} bytes in. */
  private boolean positionedRangeBuffers;
  /** Fulfills every vectored range before returning, as a filesystem without async IO does. */
  private boolean inlineRanges;
  private boolean stopAfterFirstBatch;
  private boolean failDecode;
  /** Fails the decode with an {@link Error} rather than an exception. */
  private boolean failDecodeWithError;
  /** Opts out of the expectedRow(i) check, for tests whose Hive schema is not the fixture's. */
  private boolean skipExpectedRows;
  /** Opts out of the A/B check, for tests the stock reader cannot reproduce. */
  private boolean skipNonNativeParity;
  /**
   * When set, the reader runs on this thread, as on an IO elevator thread, not on the thread that set it up.
   * A test can run more on it afterwards to see what the read left behind there.
   */
  private ExecutorService ioThread;
  private ParquetEncodedDataReader reader;
  private int decoded;
  /**
   * How many row groups had been decoded when each row group's read went out, in request order. This
   * is what lookahead looks like from outside: [0, 0, 1] is the reader a group ahead - groups 0 and 1
   * both requested before anything was decoded - while [0, 1, 2] is one group at a time, each
   * requested only once the previous one was decoded.
   */
  private final List<Integer> decodedAtRequest = new ArrayList<>();

  @BeforeClass
  public static void setUpClass() throws Exception {
    daemonConf = new HiveConf();
    HiveConf.setVar(daemonConf, ConfVars.LLAP_IO_MEMORY_MODE, "cache");
    HiveConf.setVar(daemonConf, ConfVars.LLAP_IO_MEMORY_MAX_SIZE, "64Mb");
    HiveConf.setBoolVar(daemonConf, ConfVars.LLAP_TRACK_CACHE_USAGE, false);
    HiveConf.setIntVar(daemonConf, ConfVars.LLAP_LRFU_BP_WRAPPER_SIZE, 1);
    HiveConf.setVar(daemonConf, ConfVars.LLAP_IO_ENCODE_ALLOC_SIZE, FLOOR + "b");
    smallFloor = new Configuration(daemonConf);
    HiveConf.setVar(smallFloor, ConfVars.LLAP_IO_ENCODE_ALLOC_SIZE, "1Kb");

    tmpDir = Files.createTempDirectory("llap-parquet-native");
    file = new Path(tmpDir.toString(), "data.parquet");
    writeFile(file, daemonConf);
    FileSystem fs = file.getFileSystem(daemonConf);
    fileLength = fs.getFileStatus(file).getLen();
    footer = ParquetFileReader.readFooter(
        HadoopInputFile.fromPath(file, daemonConf), ParquetMetadataConverter.NO_FILTER);
    assertEquals(ROW_GROUPS, footer.getBlocks().size());
    for (BlockMetaData block : footer.getBlocks()) {
      assertEquals(ROWS_PER_GROUP, block.getRowCount());
    }

    LlapProxy.setDaemon(true);
    LlapProxy.initializeLlapIo(daemonConf);
  }

  @AfterClass
  public static void tearDownClass() throws IOException {
    LlapProxy.close();
    FileSystem.getLocal(daemonConf).delete(new Path(tmpDir.toString()), true);
  }

  @Before
  public void setUp() {
    policy = new LowLevelLrfuCachePolicy(MAX_ALLOC, 64L << 20, daemonConf);
    allocator = TestBuddyAllocatorForceEvict.create(MAX_ALLOC, 2, 8 << 20, true, false);
    cache = new LowLevelCacheImpl(CACHE_METRICS, policy, allocator, true);
    ledger = new Ledger(cache);
    failFirstRange = false;
    planDecimal64 = true;
    unslicedBuffers = false;
    positionedRangeBuffers = false;
    inlineRanges = false;
    stopAfterFirstBatch = false;
    failDecode = false;
    failDecodeWithError = false;
    skipExpectedRows = false;
    skipNonNativeParity = false;
    ioThread = null;
    decoded = 0;
    decodedAtRequest.clear();
  }

  @After
  public void tearDown() {
    if (ioThread != null) {
      ioThread.shutdownNow();
    }
  }

  /**
   * Decimals come in the vectors the plan reads them in, not as the job's input format support says: a table
   * with a partition in a format without DECIMAL_64 reads decimals as plain decimals even when the job's
   * vectorized input formats support DECIMAL_64.
   */
  @Test
  public void testDecimalsFollowThePlansPhysicalVariation() throws Exception {
    planDecimal64 = false;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
    assertTrue(String.valueOf(run.firstBatchCols[2]), run.firstBatchCols[2] instanceof DecimalColumnVector);
  }

  /**
   * The IO elevator decodes on its own threads, which hold no plan: Utilities' work map is per thread in a
   * daemon, and only the task's thread clears its own. The decimals still follow the plan the read was set
   * up with.
   */
  @Test
  public void testDecodeOnAnIoThreadFollowsThePlan() throws Exception {
    ioThread = Executors.newSingleThreadExecutor();
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
    assertTrue(String.valueOf(run.firstBatchCols[2]), run.firstBatchCols[2] instanceof Decimal64ColumnVector);
  }

  /**
   * Decoding on an IO thread leaves no plan behind there. IO threads outlive every task, and nothing
   * clears their work maps, so a plan deserialized there would stay for the daemon's life, one per vertex
   * the thread ever decoded for. Here the job ships its plan in the conf, as a fragment does, so that the
   * IO thread could load it.
   */
  @Test
  public void testDecodeOnAnIoThreadLeavesNoPlanThere() throws Exception {
    ioThread = Executors.newSingleThreadExecutor();
    JobConf job = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    HiveConf.setBoolVar(job, ConfVars.HIVE_RPC_QUERY_PLAN, true);
    job.set(Utilities.MAPRED_MAPPER_CLASS, ExecMapper.class.getName());
    Utilities.setMapWork(job, Utilities.getMapWork(job), null, false);
    read(job, wholeFile());

    // With the serialized plan gone from the conf, only a work map can still produce it.
    JobConf probe = new JobConf(job);
    probe.unset(new Path(Utilities.getPlanPath(job), Utilities.MAP_PLAN_NAME).toUri().getPath());
    assertNotNull("the task thread's work map should hold the plan", Utilities.getMapWork(probe));
    assertNull("the IO thread's work map should hold no plan",
        ioThread.submit(() -> Utilities.getMapWork(probe)).get());
  }

  /** Whole file, every column: all rows arrive, in DEFAULT_SIZE batches, with decimals as Decimal64. */
  @Test
  public void testFullReadAllColumns() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    FileSplit split = wholeFile();
    Run run = read(job, split);

    assertEquals(ROWS, run.rows.size());
    assertTrue(run.firstBatchCols[2] instanceof Decimal64ColumnVector);
    assertEquals(2, ((Decimal64ColumnVector) run.firstBatchCols[2]).scale);
    assertEquals(Arrays.asList(1024, 476, 1024, 476, 1024, 476), run.batchSizes);
    assertEquals(ROW_GROUPS, run.counter(LlapIOCounters.SELECTED_ROWGROUPS));
    assertEquals(ROWS, run.counter(LlapIOCounters.ROWS_EMITTED));
  }

  /** A split bounded to one row group reads that group and no other. */
  @Test
  public void testSplitCoveringSecondRowGroup() throws Exception {
    List<BlockMetaData> blocks = footer.getBlocks();
    long start = blocks.get(1).getStartingPos(), end = blocks.get(2).getStartingPos();
    JobConf job = jobConf(COLUMNS, TYPES, 0, 3);
    FileSplit split = new FileSplit(file, start, end - start, (String[]) null);
    Run run = read(job, split);

    assertEquals(1, run.counter(LlapIOCounters.SELECTED_ROWGROUPS));
    assertEquals(ROWS_PER_GROUP, run.rows.size());
    // The split covers row group 1 only, so the first row emitted must be that group's first row.
    assertArrayEquals(project(expectedRow(ROWS_PER_GROUP), 0, 3), run.rows.getFirst());
  }

  /** Two adjacent splits partition the file: every row comes back exactly once, in order. */
  @Test
  public void testDisjointSplitsEmitEveryRowOnce() throws Exception {
    long cut = footer.getBlocks().get(2).getStartingPos();
    JobConf firstJob = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    FileSplit firstSplit = new FileSplit(file, 0, cut, (String[]) null);
    Run first = read(firstJob, firstSplit);
    JobConf secondJob = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    FileSplit secondSplit = new FileSplit(file, cut, fileLength - cut, (String[]) null);
    Run second = read(secondJob, secondSplit);

    assertEquals(2, first.counter(LlapIOCounters.SELECTED_ROWGROUPS));
    assertEquals(1, second.counter(LlapIOCounters.SELECTED_ROWGROUPS));
    List<Object[]> all = new ArrayList<>(first.rows);
    all.addAll(second.rows);
    assertEquals(ROWS, all.size());
    for (int i = 0; i < ROWS; ++i) {
      assertArrayEquals("row " + i, expectedRow(i), all.get(i));
    }
  }

  /** A projection of three columns yields three vectors, in the projection's order rather than the file's. */
  @Test
  public void testProjectionOrderAndSubset() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 4, 0, 3);
    FileSplit split = wholeFile();
    Run run = read(job, split);

    assertEquals(ROWS, run.rows.size());
    assertEquals(3, run.firstBatchCols.length);
    assertTrue(run.firstBatchCols[0] instanceof DoubleColumnVector);
    assertTrue(run.firstBatchCols[1] instanceof LongColumnVector);
    assertTrue(run.firstBatchCols[2] instanceof BytesColumnVector);
  }

  /** Bytes handed to the cache equal the bytes read, and the power-of-two rounding waste stays bounded. */
  @Test
  public void testCacheAllocationMatchesBytesRead() throws Exception {
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    long used = run.counter(LlapIOCounters.ALLOCATED_USED_BYTES);
    long allocated = run.counter(LlapIOCounters.ALLOCATED_BYTES);
    assertEquals(run.counter(LlapIOCounters.CACHE_MISS_BYTES), used);
    // Every buffer but the sub-floor remainder of each chunk is a power of two, so the rounding
    // overhead is bounded by one MAX_ALLOC per column chunk.
    long chunks = (long) ROW_GROUPS * 6;
    assertTrue("allocated " + allocated + " vs used " + used, allocated - used <= chunks * MAX_ALLOC);
  }

  /** Back-to-back column chunks are fetched in one read per row group rather than one read per chunk. */
  @Test
  public void testAdjacentColumnChunksReadInOneRun() throws Exception {
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2), wholeFile());

    // This fixture allocates in 4 Kb buffers, far below the cap, so what the loop below really
    // pins is that adjacent chunks merge -- the cap itself never binds here.
    int maxRun = new ParquetCacheLayout(MAX_ALLOC, FLOOR).maxRangeBytes();
    long previousEnd = -1;
    for (long[] read : run.reads) {
      assertTrue("read of " + read[1] + " exceeds the largest a range may be", read[1] <= maxRun);
      assertTrue("reads must move forward", read[0] > previousEnd - maxRun);
      previousEnd = read[0] + read[1];
    }
    // Chunks of id, big and dec sit back to back: within a row group every read starts where the
    // previous one ended, so the only jumps are the three row-group starts.
    int jumps = 0;
    previousEnd = -1;
    for (long[] read : run.reads) {
      if (read[0] != previousEnd) {
        ++jumps;
      }
      previousEnd = read[0] + read[1];
    }
    assertEquals(ROW_GROUPS, jumps);
    boolean crossesColumns = false;
    for (BlockMetaData block : footer.getBlocks()) {
      long bigStart = block.getColumns().get(1).getStartingPos();
      for (long[] read : run.reads) {
        crossesColumns |= read[0] < bigStart && read[0] + read[1] > bigStart;
      }
    }
    assertTrue("no read spans the id/big chunk boundary", crossesColumns);
    assertTrue("reads " + run.reads.size() + " should be far fewer than buffers " + run.buffers.size(),
        run.reads.size() * 3 <= run.buffers.size());
  }

  /**
   * A projection listed back to front still reads the file front to back. The misses are planned in
   * projection order, so without sorting them by offset first, adjacent chunks would never look
   * adjacent and the row group would be read column by column, backwards.
   */
  @Test
  public void testReversedProjectionStillReadsForward() throws Exception {
    Run run = read(jobConf(COLUMNS, TYPES, 5, 4, 3, 2, 1, 0), wholeFile());

    assertEquals(ROWS, run.rows.size());
    long previousEnd = -1;
    for (long[] read : run.reads) {
      assertTrue("read at " + read[0] + " goes back behind " + previousEnd, read[0] >= previousEnd);
      previousEnd = read[0] + read[1];
    }
    // All six chunks of a row group are adjacent, so the row group is one range however the columns
    // were ordered; reading them in projection order would take six.
    assertEquals(ROW_GROUPS, run.reads.size());
  }

  /** An unprojected column between two projected ones breaks the run: its bytes are never read. */
  @Test
  public void testGapBetweenProjectedChunksSplitsTheRun() throws Exception {
    Run run = read(jobConf(COLUMNS, TYPES, 0, 2), wholeFile());

    for (BlockMetaData block : footer.getBlocks()) {
      long bigStart = block.getColumns().get(1).getStartingPos();
      long bigEnd = bigStart + block.getColumns().get(1).getTotalSize();
      for (long[] read : run.reads) {
        long end = read[0] + read[1];
        assertFalse("read [" + read[0] + "," + end + ") crosses the unprojected chunk",
            read[0] < bigEnd && end > bigStart);
      }
    }
  }

  /** A chunk already in the cache is served from it: no read of the next split touches its range. */
  @Test
  public void testCachedBuffersAreNotReread() throws Exception {
    read(jobConf(COLUMNS, TYPES, 1), wholeFile());
    Run second = read(jobConf(COLUMNS, TYPES, 0, 1, 2), wholeFile());

    for (BlockMetaData block : footer.getBlocks()) {
      long bigStart = block.getColumns().get(1).getStartingPos();
      long bigEnd = bigStart + block.getColumns().get(1).getTotalSize();
      for (long[] read : second.reads) {
        long end = read[0] + read[1];
        assertFalse("read [" + read[0] + "," + end + ") re-read the cached chunk",
            read[0] < bigEnd && end > bigStart);
      }
    }
    assertTrue(second.counter(LlapIOCounters.CACHE_HIT_BYTES) > 0);
  }

  /** The footer goes through the metadata cache: the second read of a file is a hit, not a miss. */
  @Test
  public void testFooterLookupBumpsMetadataCacheCounters() throws Exception {
    // Footer cache is a @BeforeClass singleton, so an earlier test may have already populated it.
    // We only assert on the *second* read here — its counters are order-independent because the
    // second read always finds the footer that the first read of this test put in (META_HIT is 1
    // and META_MISS is 0 regardless of prior state).
    read(jobConf(COLUMNS, TYPES, 0), wholeFile());

    Run second = read(jobConf(COLUMNS, TYPES, 0), wholeFile());
    assertEquals(1, second.counter(LlapIOCounters.METADATA_CACHE_HIT));
    assertEquals(0, second.counter(LlapIOCounters.METADATA_CACHE_MISS));
  }

  /** A footer within the tail read is read with the tail, in one request. */
  @Test
  public void testFooterWithinTailReadIsOneRequest() throws Exception {
    Path copy = new Path(tmpDir.toString(), "one-request.parquet");
    FileSystem.getLocal(daemonConf).copyFromLocalFile(false, true, file, copy);
    CountingFileSystem.reset();
    LlapProxy.getIo().parquet().getFooterBuffersFromCache(copy, countingJob(), null, "one-request-footer", null);
    assertEquals(1, CountingFileSystem.SEEKS.get());
  }

  /** A synthetic file key holds the file's length, so a footer read under it looks up no status for the length. */
  @Test
  public void testFooterUnderSyntheticKeySkipsStatusLookup() throws Exception {
    Path copy = new Path(tmpDir.toString(), "synthetic-key.parquet");
    FileSystem local = FileSystem.getLocal(daemonConf);
    local.copyFromLocalFile(false, true, file, copy);
    CountingFileSystem.reset();
    LlapProxy.getIo().parquet().getFooterBuffersFromCache(copy, countingJob(), null, "status-footer", null);
    int lookupsWithoutLength = CountingFileSystem.STATUS_LOOKUPS.get();

    CountingFileSystem.reset();
    MemoryBufferOrBuffers footerData = LlapProxy.getIo().parquet().getFooterBuffersFromCache(
        copy, countingJob(), null, new SyntheticFileId(local.getFileStatus(copy)), null);
    // RawLocalFileSystem.open() looks up the status itself; the synthetic key saves only the explicit lookup.
    assertEquals(lookupsWithoutLength - 1, CountingFileSystem.STATUS_LOOKUPS.get());
    assertEquals(1, CountingFileSystem.SEEKS.get());
    assertCachedFooterMatchesFile(footerData, copy);
  }

  /** A footer larger than the tail read is read on its own and comes back whole. */
  @Test
  public void testFooterLargerThanTailRead() throws Exception {
    int columns = 2000;
    Types.MessageTypeBuilder builder = Types.buildMessage();
    for (int i = 0; i < columns; i++) {
      builder.optional(PrimitiveTypeName.INT64).named("wide_column_" + i);
    }
    MessageType schema = builder.named("wide");
    Path wide = new Path(tmpDir.toString(), "wide.parquet");
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(wide).withConf(daemonConf).withType(schema)
        .build()) {
      Group row = new SimpleGroupFactory(schema).newGroup();
      for (int i = 0; i < columns; i++) {
        row.append("wide_column_" + i, (long) i);
      }
      writer.write(row);
    }
    FileSystem fs = wide.getFileSystem(daemonConf);
    long length = fs.getFileStatus(wide).getLen();
    byte[] trailer = new byte[4];
    try (FSDataInputStream in = fs.open(wide)) {
      in.readFully(length - 8, trailer);
    }
    assertTrue("footer fits in the tail read", BytesUtils.readIntLittleEndian(trailer, 0) > 64 * 1024);

    CountingFileSystem.reset();
    MemoryBufferOrBuffers footerData =
        LlapProxy.getIo().parquet().getFooterBuffersFromCache(wide, countingJob(), null, "wide-footer", null);
    assertEquals("the tail, then the footer", 2, CountingFileSystem.SEEKS.get());
    assertCachedFooterMatchesFile(footerData, wide);
  }

  /** A file shorter than the Parquet trailer is refused as not Parquet, not read before its start. */
  @Test
  public void testFooterOfAFileTooShortForParquetIsRefused() throws Exception {
    assertFooterRefused(tmpFile("tiny.parquet", new byte[] {1, 2, 3, 4, 5}), "not a Parquet file");
  }

  /**
   * The footer of a file without the Parquet magic at its tail, or whose footer would start outside it, is refused,
   * and nothing is cached for it.
   */
  @Test
  public void testFooterOfANonParquetFileIsRefusedUncached() throws Exception {
    byte[] noMagic = new byte[1000];
    noMagic[999] = 'X';
    assertFooterRefused(tmpFile("no-magic.parquet", noMagic), "Expected magic number");
    byte[] footerOutside = new byte[1000];
    // a footer length of 2000 bytes before "PAR1", in a 1000-byte file
    footerOutside[992] = (byte) 0xD0;
    footerOutside[993] = 0x07;
    System.arraycopy(ParquetFileWriter.MAGIC, 0, footerOutside, 996, 4);
    assertFooterRefused(tmpFile("footer-outside.parquet", footerOutside), "not within the file");
    // the same with "PARE", the magic of an encrypted footer, which passes the magic check
    System.arraycopy(ParquetFileWriter.EFMAGIC, 0, footerOutside, 996, 4);
    assertFooterRefused(tmpFile("encrypted-footer-outside.parquet", footerOutside), "not within the file");
  }

  private static Path tmpFile(String name, byte[] bytes) throws IOException {
    return new Path(Files.write(tmpDir.resolve(name), bytes).toUri());
  }

  /** The footer read refuses the file, twice: a refused footer is not cached. */
  private static void assertFooterRefused(Path path, String reason) {
    for (int attempt = 0; attempt < 2; ++attempt) {
      IOException e = assertThrows(IOException.class, () -> LlapProxy.getIo().parquet().getFooterBuffersFromCache(
          path, new JobConf(daemonConf), null, path.getName(), null));
      assertTrue(e.getMessage(), e.getMessage().contains(reason));
    }
  }

  private static JobConf countingJob() {
    JobConf job = new JobConf(daemonConf);
    job.set("fs.file.impl", CountingFileSystem.class.getName());
    job.setBoolean("fs.file.impl.disable.cache", true);
    return job;
  }

  /** The cached footer parses to the same schema and row groups as the file's own footer. */
  private static void assertCachedFooterMatchesFile(MemoryBufferOrBuffers footerData, Path path) throws IOException {
    ParquetMetadata cached = ParquetFileReader.readFooter(
        new ParquetFooterInputFromCache(footerData), ParquetMetadataConverter.NO_FILTER);
    ParquetMetadata expected = ParquetFileReader.readFooter(
        HadoopInputFile.fromPath(path, daemonConf), ParquetMetadataConverter.NO_FILTER);
    assertEquals(expected.getFileMetaData().getSchema(), cached.getFileMetaData().getSchema());
    assertEquals(expected.getBlocks().toString(), cached.getBlocks().toString());
  }

  /** A Parquet fragment fills in the same counters the LLAP IO summary already shows for an ORC one. */
  @Test
  public void testFragmentCountersParityWithOrc() throws Exception {
    // The LLAP IO summary is emitted from QueryFragmentCounters#toString(). ORC populates FILE,
    // STRIPES, TOTAL_IO_TIME_NS and HDFS_TIME_NS for every fragment; the native Parquet reader
    // should populate the same fields so a Parquet fragment shows up in the summary the same way.
    // (TABLE is only set when LLAP_TRACK_CACHE_USAGE is on, which this test's fixture disables.)
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROW_GROUPS, run.counter(LlapIOCounters.SELECTED_ROWGROUPS));
    assertTrue("TOTAL_IO_TIME_NS not recorded",
        run.counter(LlapIOCounters.TOTAL_IO_TIME_NS) > 0);
    assertTrue("HDFS_TIME_NS not recorded",
        run.counter(LlapIOCounters.HDFS_TIME_NS) > 0);
    assertEquals("exactly one of metadata hit/miss should be bumped per fragment", 1,
        run.counter(LlapIOCounters.METADATA_CACHE_HIT)
            + run.counter(LlapIOCounters.METADATA_CACHE_MISS));

    String summary = run.fragmentCounters.toString();
    assertTrue("FILE descriptor missing from summary: " + summary,
        summary.contains(file.toString()));
    assertTrue("STRIPES descriptor missing from summary: " + summary,
        summary.contains("0," + ROW_GROUPS));
  }

  /** The reader runs a row group ahead: group n+1 is requested while group n is still decoding. */
  @Test
  public void testNextRowGroupIsRequestedBeforeCurrentDecodes() throws Exception {
    read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    // Row group 1's request goes out before row group 0 is decoded; row group 2's after it.
    assertEquals(Arrays.asList(0, 0, 1), decodedAtRequest);
  }

  /**
   * The lookahead is bounded by the cache memory one IO thread may hold, and it starts the next row
   * group only if that group and the one already in flight fit in it together. The budget is the
   * daemon's cache size over its IO thread count, and with the daemon's real numbers it never binds,
   * so this test sizes it deliberately: one row group and a half, which is room for the group in
   * flight but never for two. It has to sit on that side of the budget rather than simply be tiny - a
   * budget below a single group would also stop the lookahead, and then the test could not tell
   * whether the group in flight was counted at all.
   */
  @Test
  public void testLookaheadStopsWhenTheBudgetIsTooSmall() throws Exception {
    // Six row groups of cache over four IO threads, so the per-thread budget is the one and a half
    // this test wants. More than one thread on purpose: with one, dropping the division by the thread
    // count would not change the budget and the test would not notice. Only the reader reads this
    // conf - the cache and the allocator come from the fixture's daemonConf.
    HiveConf oneGroupAndAHalf = new HiveConf(daemonConf);
    HiveConf.setIntVar(oneGroupAndAHalf, ConfVars.LLAP_IO_THREADPOOL_SIZE, 4);
    HiveConf.setVar(oneGroupAndAHalf, ConfVars.LLAP_IO_MEMORY_MAX_SIZE,
        Long.toString(largestRowGroupBytes(0, 1, 2, 3, 4, 5) * 6));
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile(), oneGroupAndAHalf);

    assertEquals(ROWS, run.rows.size());
    // The lookahead never fired: one request per row group, each going out only once the previous
    // group had been decoded. Room for two would have made this [0, 0, 1], as the test above asserts.
    assertEquals(Arrays.asList(0, 1, 2), decodedAtRequest);
  }

  /**
   * A stream that does its vectored reads on the calling thread gets no lookahead. There is nothing
   * to overlap with - the bytes are already there when readVectored returns - so starting the next
   * row group early would only double the cache memory the fragment holds locked, and buy nothing.
   * The reader has to notice that from the futures it got back: VECTOREDIO_BUFFERS_SLICED and the
   * other stream capabilities say nothing about whether the implementation is asynchronous.
   */
  @Test
  public void testNoLookaheadWhenTheStreamReadsInline() throws Exception {
    inlineRanges = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
    // One request per row group, each going out only after the previous group was decoded. The same
    // read over the local filesystem's asynchronous readVectored is [0, 0, 1], as the test above
    // asserts, so this is the lookahead being dropped and not the fixture failing to reach it.
    assertEquals(Arrays.asList(0, 1, 2), decodedAtRequest);
  }

  /**
   * The inline stream is noticed on a lookahead fetch too. With the first row group already cached, the
   * first fetch issues no reads and so cannot tell; the lookahead of the second is the first to read, and
   * the third row group has to wait for the second to be decoded.
   */
  @Test
  public void testNoLookaheadWhenTheStreamReadsInlineBehindACachedRowGroup() throws Exception {
    long firstGroupEnd = footer.getBlocks().get(1).getStartingPos();
    read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), new FileSplit(file, 0, firstGroupEnd, (String[]) null));
    decoded = 0;
    decodedAtRequest.clear();

    inlineRanges = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
    // Row group 1 is requested before anything was decoded, as the lookahead of the cached group 0;
    // row group 2 only once group 1 had been. Detecting on the first fetch alone gives [0, 1].
    assertEquals(Arrays.asList(0, 2), decodedAtRequest);
  }

  /** An allocator that hands back whole pooled buffers instead of exact slices still reads every row. */
  @Test
  public void testPooledBuffersReadEveryRow() throws Exception {
    unslicedBuffers = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
  }

  /** A pooled buffer longer than the range it was taken for is read only as far as that range. */
  @Test
  public void testPooledBufferIsLimitedToItsRange() throws Exception {
    unslicedBuffers = true;
    // The second read of a run takes a pooled buffer that the first left longer than the range.
    read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());
    Run run = read(jobConf(COLUMNS, TYPES, 3), wholeFile());

    assertEquals(ROWS, run.rows.size());
  }

  /**
   * A filesystem may hand a range back as a view into a bigger buffer of its own, positioned at the
   * range's bytes rather than at zero - readVectored's contract says nothing about the position. The
   * local filesystem always returns position zero, so this stream fulfills the ranges itself, from a
   * poisoned array with the bytes in the middle.
   */
  @Test
  public void testRangeBuffersPositionedInsideABiggerBufferReadEveryRow() throws Exception {
    positionedRangeBuffers = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
  }

  /** An IO failure mid-range surfaces as the split's error and leaves no buffer allocated or locked. */
  @Test
  public void testFailedRangeAbortsTheSplitWithoutLeaks() throws Exception {
    failFirstRange = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertNotNull("the failed range must surface", run.error);
    assertTrue(String.valueOf(run.error), String.valueOf(run.error).contains("boom"));
    assertEquals(0, run.rows.size());
    ledger.assertNothingLeaked();
  }

  /**
   * The stock reader, as after a fallback, reads a file the native reader cached and one of whose pieces was
   * since evicted, a piece that ends where cutting at the maximum allocation has no boundary: it reads the gap
   * and caches it as that piece.
   */
  @Test
  public void testStockReadOfANativelyCachedFileWithAnEvictedPiece() throws Exception {
    JobConf job = jobConfAtDefaultFloor();
    read(job, wholeFile(), smallFloor);
    Object fileKey = LlapHiveUtils.createFileIdUsingFS(file.getFileSystem(daemonConf), file, daemonConf);
    List<long[]> evicted = evictPieces(fileKey, (offset, size, end) -> {
      long pieceEnd = offset + size;
      return pieceEnd != end && pieceEnd % MAX_ALLOC != 0 ? List.of(new long[] {offset, pieceEnd}) : null;
    });

    assertStockRowsAndCachedPieces(job, fileKey, evicted);
  }

  /**
   * The stock reader caches a gap of several pieces as those pieces, on the layout of the daemon's allocator and
   * configuration: cut at the maximum allocation, a chunk's tail of pieces below it would be one buffer.
   */
  @Test
  public void testStockReadRecachesAnEvictedTailAsItsPieces() throws Exception {
    JobConf job = jobConfAtDefaultFloor();
    read(job, wholeFile(), smallFloor);
    Object fileKey = LlapHiveUtils.createFileIdUsingFS(file.getFileSystem(daemonConf), file, daemonConf);
    List<long[]> evicted = evictPieces(fileKey, (offset, size, end) -> {
      List<long[]> tail = new ArrayList<>();
      for (int piece : SMALL_FLOOR_LAYOUT.bufferSizes(end - offset)) {
        tail.add(new long[] {offset, offset + piece});
        offset += piece;
      }
      return size < MAX_ALLOC && tail.size() > 1 ? tail : null;
    });

    assertStockRowsAndCachedPieces(job, fileKey, evicted);
  }

  /**
   * A job at the default hive.llap.io.encode.alloc.size while the daemon's (smallFloor) is 1Kb: the job conf HS2
   * ships does not have to carry the daemon's setting.
   */
  private static JobConf jobConfAtDefaultFloor() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    job.set(ConfVars.LLAP_IO_ENCODE_ALLOC_SIZE.varname, ConfVars.LLAP_IO_ENCODE_ALLOC_SIZE.getDefaultValue());
    return job;
  }

  /** A choice of cached pieces to evict, given a piece of a column chunk: null to look further. */
  private interface PieceChoice {
    List<long[]> choose(long offset, int size, long chunkEnd);
  }

  /** Evicts the first pieces of the native layout the choice picks; offsets here are relative to a chunk. */
  private List<long[]> evictPieces(Object fileKey, PieceChoice choice) {
    for (BlockMetaData block : footer.getBlocks()) {
      for (ColumnChunkMetaData chunk : block.getColumns()) {
        long start = chunk.getStartingPos(), offset = 0, end = chunk.getTotalSize();
        for (int size : SMALL_FLOOR_LAYOUT.bufferSizes(end)) {
          List<long[]> chosen = choice.choose(offset, size, end);
          if (chosen != null) {
            List<long[]> evicted = new ArrayList<>();
            for (long[] piece : chosen) {
              evicted.add(new long[] {start + piece[0], start + piece[1]});
              DiskRangeList hit = cache.getFileData(fileKey, new DiskRangeList(start + piece[0], start + piece[0] + 1),
                  0, CacheChunk::new, null, new BooleanRef());
              LlapDataBuffer buffer = (LlapDataBuffer) ((CacheChunk) hit).getBuffer();
              assertEquals(start + piece[0], hit.getOffset());
              cache.decRefBuffer(buffer);
              assertEquals(LlapCacheableBuffer.INVALIDATE_OK, buffer.invalidate());
              cache.notifyEvicted(buffer);
            }
            return evicted;
          }
          offset += size;
        }
      }
    }
    throw new AssertionError("no column chunk has the pieces to evict");
  }

  /** The stock reader returns every row, and caches each evicted piece again as it was. */
  private void assertStockRowsAndCachedPieces(JobConf job, Object fileKey, List<long[]> evicted) throws Exception {
    List<Object[]> rows = readNonNative(job, wholeFile(), smallFloor);

    assertEquals(ROWS, rows.size());
    for (int i = 0; i < ROWS; ++i) {
      assertArrayEquals("row " + i, project(expectedRow(i), 0, 1, 2, 3, 4, 5), rows.get(i));
    }
    long from = evicted.getFirst()[0], to = evicted.getLast()[1];
    List<Long> expected = new ArrayList<>(), cached = new ArrayList<>();
    evicted.forEach(piece -> Collections.addAll(expected, piece[0], piece[1]));
    for (DiskRangeList hit = cache.getFileData(fileKey, new DiskRangeList(from, to), 0, CacheChunk::new, null,
        new BooleanRef()); hit != null; hit = hit.next) {
      assertTrue("re-cached: " + hit, hit.hasData());
      Collections.addAll(cached, hit.getOffset(), hit.getEnd());
      cache.decRefBuffer(((CacheChunk) hit).getBuffer());
    }
    assertEquals(expected, cached);
    ledger.assertNothingLeaked();
  }

  /** Stopping the reader while the next row group is in flight releases it instead of leaking it. */
  @Test
  public void testStopWithNextRowGroupInFlightReleasesIt() throws Exception {
    stopAfterFirstBatch = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertTrue("stopped after the first row group", run.rows.size() < ROWS);
    assertTrue("row group 1 had been requested", run.reads.size() > 1);
    ledger.assertNothingLeaked();
  }

  /** A failure in the consumer's decode still releases the buffers the reader had handed downstream. */
  @Test
  public void testDecodeFailureReleasesCachedBuffers() throws Exception {
    failDecode = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2), wholeFile());

    assertNotNull(run.error);
    assertTrue(String.valueOf(run.error), String.valueOf(run.error).contains("decode failed"));
    ledger.assertNothingLeaked();
  }

  /**
   * An {@link Error} on the decode path is reported like any other failure. It would be easy to
   * catch only Exception here, and an OutOfMemoryError or a failed assertion out of the allocator or
   * the column readers would then escape the IO thread without ever reaching the consumer: the
   * buffers it had been handed stay locked, and {@code next()} waits forever for a setDone that is
   * not coming. So an Error has to arrive as an error, and the buffers have to come back.
   */
  @Test
  public void testDecodeErrorIsReportedAndReleasesBuffers() throws Exception {
    failDecodeWithError = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2), wholeFile());

    assertTrue(String.valueOf(run.error), run.error instanceof AssertionError);
    assertEquals("decode exploded", run.error.getMessage());
    assertFalse("setDone must not be reached after a failure", run.done);
    ledger.assertNothingLeaked();
  }

  /** When another writer wins the race to cache a chunk, our copy is freed and the cached one is used. */
  @Test
  public void testCollisionKeepsTheCachedCopyAndFreesOurs() throws Exception {
    ledger.collide = true;
    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
    assertEquals("every buffer we allocated was refused and freed", ledger.allocated.size(), ledger.freed.size());
    assertTrue("nothing of ours reached the cache", ledger.accepted.isEmpty());
  }

  /** A SARG no row group can satisfy prunes them all: no group is selected and no row is emitted. */
  @Test
  public void testSargPrunesAllRowGroups() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 3);
    setSarg(job, SearchArgumentFactory.newBuilder()
        .equals("id", PredicateLeaf.Type.LONG, (long) ROWS + 1).build());
    Run run = read(job, wholeFile());

    assertEquals(0, run.counter(LlapIOCounters.SELECTED_ROWGROUPS));
    assertEquals(0, run.rows.size());
    assertEquals(0, run.counter(LlapIOCounters.ROWS_EMITTED));
  }

  /** A SARG that only one row group's statistics allow keeps exactly that group. */
  @Test
  public void testSargKeepsMatchingRowGroup() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 3);
    long lo = 2 * ROWS_PER_GROUP + 100, hi = lo + 50;
    setSarg(job, SearchArgumentFactory.newBuilder().between("id", PredicateLeaf.Type.LONG, lo, hi).build());
    Run run = read(job, wholeFile());

    assertEquals(1, run.counter(LlapIOCounters.SELECTED_ROWGROUPS));
    assertEquals(ROWS_PER_GROUP, run.rows.size());
    // Pins which group survived: assertExpectedRows derives each block's offset from its own first
    // row, so it would be just as happy with a wrong-but-self-consistent group.
    assertArrayEquals(project(expectedRow(2 * ROWS_PER_GROUP), 0, 3), run.rows.getFirst());
  }

  /** The second read of the same chunks is all hits, reuses the very same buffers, and yields the same rows. */
  @Test
  public void testSecondReadHitsCache() throws Exception {
    long chunkBytes = projectedChunkBytes(1, 3);
    Run cold = read(jobConf(COLUMNS, TYPES, 1, 3), wholeFile());
    Run warm = read(jobConf(COLUMNS, TYPES, 1, 3), wholeFile());

    assertEquals(0, cold.counter(LlapIOCounters.CACHE_HIT_BYTES));
    assertEquals(chunkBytes, cold.counter(LlapIOCounters.CACHE_MISS_BYTES));
    assertEquals(chunkBytes, warm.counter(LlapIOCounters.CACHE_HIT_BYTES));
    assertEquals(0, warm.counter(LlapIOCounters.CACHE_MISS_BYTES));
    assertTrue(CACHE_METRICS.getCacheHitBytes() >= chunkBytes);

    assertEquals(cold.rows.size(), warm.rows.size());
    for (int i = 0; i < ROWS; ++i) {
      assertArrayEquals("row " + i, cold.rows.get(i), warm.rows.get(i));
    }
    assertEquals(new HashSet<>(cold.buffers), new HashSet<>(warm.buffers));
    assertTrue(cold.buffers.size() > 1);
    for (MemoryBuffer b : warm.buffers) {
      assertFalse(b.toString(), ((LlapAllocatorBuffer) b).isLocked());
    }
  }

  /** A split the cache serves whole never opens the file; a cold one opens it once. */
  @Test
  public void testFullyCachedReadDoesNotOpenTheFile() throws Exception {
    Run cold = read(jobConf(COLUMNS, TYPES, 1, 3), wholeFile());
    Run warm = read(jobConf(COLUMNS, TYPES, 1, 3), wholeFile());

    assertEquals(1, cold.opens);
    assertEquals(0, warm.opens);
    assertEquals(ROWS, warm.rows.size());
  }

  /**
   * A file the native reader cached is found whole by the fallback reader. Both readers write into
   * the same cache - the fallback one through {@link LlapCacheAwareFs}, which splits parquet's
   * positioned reads along the column-chunk boundaries and looks each piece up - and both cut a chunk
   * into buffers with {@link ParquetCacheLayout}, so each finds what the other cached.
   *
   * <p>Both orders are tested: here the fallback reader finds what the native reader wrote, and in
   * the test below the native reader finds what the fallback reader wrote.
   */
  @Test
  public void testFallbackReaderFindsWhatTheNativeReaderCached() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    Run nativeRun = read(job, wholeFile());
    assertEquals(ROWS, nativeRun.rows.size());

    int allocatedBefore = ledger.allocated.size();
    List<Object[]> fallbackRows = readThroughCacheAwareFs(job, wholeFile());

    assertEquals(ROWS, fallbackRows.size());
    for (int i = 0; i < ROWS; ++i) {
      assertArrayEquals("row " + i, expectedRow(i), fallbackRows.get(i));
    }
    // Every byte came out of the cache: an allocation here would mean the fallback reader found a
    // gap in what the native reader cached, so the two cut the chunk differently.
    assertEquals("the fallback read allocated instead of hitting the cache",
        allocatedBefore, ledger.allocated.size());
    ledger.assertNothingLeaked();
  }

  /** And the other way round: the native reader finds what the fallback reader cached. */
  @Test
  public void testNativeReaderFindsWhatTheFallbackReaderCached() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    long chunkBytes = projectedChunkBytes(0, 1, 2, 3, 4, 5);
    List<Object[]> fallbackRows = readThroughCacheAwareFs(job, wholeFile());
    assertEquals(ROWS, fallbackRows.size());

    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
    // Not just "some hits": every projected chunk byte of every row group has to be found, since a
    // chunk the native reader cannot match whole is one it fetches and caches again.
    assertEquals(chunkBytes, run.counter(LlapIOCounters.CACHE_HIT_BYTES));
    assertEquals(0, run.counter(LlapIOCounters.CACHE_MISS_BYTES));
    assertTrue("nothing should have been read from the file", run.reads.isEmpty());
  }

  /**
   * The fallback reader re-caches a hole in a chunk the native reader cached, on the boundaries the
   * native reader used. This is the case the two tests above cannot reach: with the whole chunk
   * cached the fallback reader never has a gap to fill, and a gap is the only thing that makes it
   * look at where the buffer boundaries are. One buffer is evicted here to produce exactly that, as
   * a loaded cache does on its own.
   *
   * <p>The evicted buffer is one whose start is not a multiple of the allocator's maximum, a boundary
   * the layout leaves wherever it splits a chunk's remainder, so the fallback reader has to accept a
   * hole that starts there.
   */
  @Test
  public void testFallbackReaderRefillsAHoleOnTheNativeReaderBoundaries() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    Run nativeRun = read(job, wholeFile());
    assertEquals(ROWS, nativeRun.rows.size());

    long holeAt = evictBufferOnAnUnalignedBoundary();
    assertNotEquals("the hole should start on a split boundary, not a multiple of MAX_ALLOC",
        0, holeAt % MAX_ALLOC);

    List<Object[]> fallbackRows = readThroughCacheAwareFs(job, wholeFile());

    assertEquals(ROWS, fallbackRows.size());
    for (int i = 0; i < ROWS; ++i) {
      assertArrayEquals("row " + i, expectedRow(i), fallbackRows.get(i));
    }
    ledger.assertNothingLeaked();
  }

  /**
   * And the native reader fills a hole the policy left in what the stock reader cached: it finds every
   * piece around the hole and reads only the hole, so the stock reader cached on the boundaries the
   * native reader looks pieces up by, the unaligned one included.
   */
  @Test
  public void testNativeReaderRefillsAHoleInWhatTheStockReaderCached() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5);
    long chunkBytes = projectedChunkBytes(0, 1, 2, 3, 4, 5);
    assertEquals(ROWS, readThroughCacheAwareFs(job, wholeFile()).size());

    long holeAt = evictBufferOnAnUnalignedBoundary();
    assertNotEquals("the hole should start on a split boundary, not a multiple of MAX_ALLOC",
        0, holeAt % MAX_ALLOC);

    Run run = read(jobConf(COLUMNS, TYPES, 0, 1, 2, 3, 4, 5), wholeFile());

    assertEquals(ROWS, run.rows.size());
    assertEquals("only the hole is read", 1, run.reads.size());
    long[] hole = run.reads.getFirst();
    assertEquals(holeAt, hole[0]);
    assertEquals(hole[1], run.counter(LlapIOCounters.CACHE_MISS_BYTES));
    assertEquals(chunkBytes - hole[1], run.counter(LlapIOCounters.CACHE_HIT_BYTES));
  }

  /**
   * Evicts one cached buffer whose chunk-relative start is not a multiple of {@link #MAX_ALLOC},
   * returning that absolute offset. Which buffer that is comes from the layout rather than from
   * guesswork: the chunk is decomposed exactly as whoever cached it decomposed it, and the first
   * boundary that is not a multiple of MAX_ALLOC is the one taken.
   */
  private long evictBufferOnAnUnalignedBoundary() {
    ParquetCacheLayout layout = new ParquetCacheLayout(MAX_ALLOC, FLOOR);
    for (BlockMetaData block : footer.getBlocks()) {
      for (ColumnChunkMetaData chunk : block.getColumns()) {
        long offset = 0;
        for (int size : layout.bufferSizes(chunk.getTotalSize())) {
          if (offset > 0 && offset % MAX_ALLOC != 0) {
            long absolute = chunk.getStartingPos() + offset;
            evictBufferAt(absolute);
            return absolute;
          }
          offset += size;
        }
      }
    }
    throw new AssertionError("no chunk in the fixture has a buffer boundary that is not a multiple of " + MAX_ALLOC);
  }

  /** Drops the cached buffer that starts at this offset, as the eviction policy would. */
  private void evictBufferAt(long offset) {
    assertNotNull("nothing has been cached yet", ledger.lastFileKey);
    DiskRangeList probe = new DiskRangeList(offset, offset + 1);
    DiskRangeList got = cache.getFileData(ledger.lastFileKey, probe, 0,
        ParquetCacheLayout.CACHE_CHUNK_FACTORY, null, new BooleanRef());
    assertTrue("offset " + offset + " is not cached", got.hasData());
    LlapAllocatorBuffer buffer = (LlapAllocatorBuffer) ((CacheChunk) got).getBuffer();
    assertEquals("the probe did not land on a buffer boundary", offset, got.getOffset());
    // The lock getFileData just took, then the eviction itself. Invalidate leaves the entry in the
    // cache's map; the next getFileData that cannot lock it drops it and reports the range missing,
    // which is the state this test wants to hand the fallback reader.
    cache.decRefBuffer(buffer);
    assertEquals(LlapAllocatorBuffer.INVALIDATE_OK, buffer.invalidate());
  }

  /** A Hive column the file does not have reads back as nulls instead of failing the split. */
  @Test
  public void testMissingTrailingColumnReadsAsNulls() throws Exception {
    // The Hive schema has a column the file does not, so expectedRow(i) does not describe these
    // rows; the stock reader resolves the missing column the same way, so the A/B check still holds.
    skipExpectedRows = true;
    Run run = read(jobConf(COLUMNS + ",extra", TYPES + ",string", 0, 6), wholeFile());

    assertEquals(ROWS, run.rows.size());
    assertTrue(run.firstBatchCols[1] instanceof BytesColumnVector);
    for (int i : new int[] {0, 1500, ROWS - 1}) {
      assertArrayEquals("row " + i, new Object[] {(long) i, null}, run.rows.get(i));
    }
  }

  /**
   * The four ways an Iceberg Hive schema can disagree with the file's, in one read: an order of its
   * own (ratio before id, and three of the file's columns dropped), a column the file does not have
   * that an initial default fills in ("added" -> 42), a dropped-and-recreated column, which Iceberg
   * marks with the DUMMY_FOR_RECREATED_FIELD_IN_FILESCHEMA placeholder so that the stale bytes read
   * back as null instead of as the recreated column, and a column that merely moved ("name" is last
   * here, fourth in the file). Rows 7 and 1500 are in the sample because name is null every seventh
   * row, so a null that comes from the file still has to survive the evolution, and because the
   * column readers are rebuilt per row group, so a default filled in for the first group only fails
   * at the boundary.
   */
  @Test
  public void testEvolvedColumnsReorderedDefaultedAndRecreated() throws Exception {
    // Neither ground truth applies. expectedRow(i) is a row of the fixture's six file columns and
    // assertExpectedRows only picks indices out of it, but two of the five values below come from the
    // Hive schema rather than the file - the recreated column's null and the defaulted 42 - so no
    // projection of expectedRow(i) can produce this row. And the stock reader has no initial-defaults
    // plumbing, so it would emit null for "added" where the native path emits 42.
    skipExpectedRows = true;
    skipNonNativeParity = true;
    String columns = "ratio,id,<<DUMMY_FOR_RECREATED_FIELD_IN_FILESCHEMA>>,added,name";
    Run run = read(jobConf(columns, "double,int,string,int,string", 0, 1, 2, 3, 4), wholeFile(),
        Map.of("added", 42));

    assertEquals(ROWS, run.rows.size());
    assertTrue(run.firstBatchCols[2] instanceof BytesColumnVector);
    assertTrue(run.firstBatchCols[3] instanceof LongColumnVector);
    assertTrue(run.firstBatchCols[3].isRepeating);
    // Values in Hive order: ratio, id, the recreated column, added, name.
    for (int i : new int[] {0, 7, 1500, ROWS - 1}) {
      assertArrayEquals("row " + i, new Object[] {ratio(i), (long) i, null, 42L, i % 7 == 0 ? null : "name-" + i},
          run.rows.get(i));
    }
  }

  /**
   * A column that holds one value for the whole batch comes back flagged repeating. That only
   * happens because the consumer seeds the flag before readBatch: the column readers only ever
   * clear it, never raise it, so without the seed no batch would be repeating. BOOLEAN because
   * parquet does not dictionary-encode booleans - on a dictionary-encoded page the ids vector starts
   * out non-repeating, and the flag ends up false whatever the column holds.
   */
  @Test
  public void testConstantColumnIsFlaggedRepeating() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(PrimitiveTypeName.BOOLEAN).named("flag")
        .named("hive_schema");
    Path constantFile = new Path(tmpDir.toString(), "constant-flag.parquet");
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(constantFile).withConf(daemonConf).withType(schema).build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(schema);
      for (int i = 0; i < ROWS_PER_GROUP; ++i) {
        writer.write(factory.newGroup().append("flag", true));
      }
    }
    ParquetMetadata constantFooter = ParquetFileReader.readFooter(
        HadoopInputFile.fromPath(constantFile, daemonConf), ParquetMetadataConverter.NO_FILTER);
    // Pins the premise rather than assuming it: on a dictionary-encoded page decodeDictionaryIds
    // ANDs in a fresh ids vector that starts out non-repeating, so the flag would come back false
    // whatever the column holds and the assertion below would prove nothing.
    assertFalse("a dictionary page would make this test useless",
        constantFooter.getBlocks().getFirst().getColumns().getFirst().hasDictionaryPage());
    // A different file, so expectedRow(i) - the fixture's six columns - does not describe these
    // rows. Parity does, and the capturing consumer expands the repeating vector like any other.
    skipExpectedRows = true;
    long length = constantFile.getFileSystem(daemonConf).getFileStatus(constantFile).getLen();

    Run run = read(jobConf("flag", "boolean", 0),
        new FileSplit(constantFile, 0, length, (String[]) null));

    assertTrue(run.firstBatchCols[0].isRepeating);
  }

  /**
   * A value inside a row group's statistics but absent from its bloom filter drops the group, and a value
   * the group holds keeps it. big holds multiples of 1_000_003, so one past a held value is absent.
   */
  @Test
  public void testBloomFilterPrunesWhatStatisticsKeep() throws Exception {
    Path bloomFile = new Path(tmpDir.toString(), "bloom.parquet");
    writeFile(bloomFile, daemonConf, builder -> builder.withBloomFilterEnabled("big", true));
    long length = bloomFile.getFileSystem(daemonConf).getFileStatus(bloomFile).getLen();
    FileSplit split = new FileSplit(bloomFile, 0, length, (String[]) null);
    JobConf job = jobConf(COLUMNS, TYPES, 0, 1);

    setSarg(job, SearchArgumentFactory.newBuilder()
        .equals("big", PredicateLeaf.Type.LONG, bigValue(1) + 1).build());
    assertEquals(0, read(job, split).counter(LlapIOCounters.SELECTED_ROWGROUPS));

    setSarg(job, SearchArgumentFactory.newBuilder()
        .equals("big", PredicateLeaf.Type.LONG, bigValue(1)).build());
    assertEquals(1, read(job, split).counter(LlapIOCounters.SELECTED_ROWGROUPS));
  }

  /** Row numbering follows the file, not the emitted stream: the rows jump across a pruned group. */
  @Test
  public void testStartRowInFileSkipsPrunedRowGroup() throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 3);
    setSarg(job, SearchArgumentFactory.newBuilder()
        .in("id", PredicateLeaf.Type.LONG, 100L, (long) 2 * ROWS_PER_GROUP + 1000).build());
    Run run = read(job, wholeFile());

    assertEquals(2, run.counter(LlapIOCounters.SELECTED_ROWGROUPS));
    // Groups 0 and 2 are selected, so row group 2 follows row group 0 with nothing in between.
    assertArrayEquals(project(expectedRow(3000), 0, 3), run.rows.get(ROWS_PER_GROUP));
  }

  /** With LLAP_IO_CACHE_ONLY on, a chunk that is not cached fails the split instead of going to HDFS. */
  @Test
  public void testCacheOnlyReadThrowsOnColdData() throws Exception {
    read(jobConf(COLUMNS, TYPES, 0, 3), wholeFile());
    JobConf job = jobConf(COLUMNS, TYPES, 1);
    HiveConf.setBoolVar(job, ConfVars.LLAP_IO_CACHE_ONLY, true);
    Run run = read(job, wholeFile());

    assertTrue(String.valueOf(run.error), run.error instanceof IOException);
    assertTrue(run.error.getMessage(), run.error.getMessage().contains("cache only"));
    assertFalse(run.done);
    assertEquals(0, run.rows.size());
  }

  /** With no file key to be had the read still works, it just does not touch the data cache at all. */
  @Test
  public void testNoFileKeyReadsUncached() throws Exception {
    HiveConf noKeyConf = new HiveConf(daemonConf);
    HiveConf.setBoolVar(noKeyConf, ConfVars.LLAP_CACHE_ALLOW_SYNTHETIC_FILEID, false);
    Run run = read(jobConf(COLUMNS, TYPES, 0, 2), wholeFile(), noKeyConf);

    assertEquals(ROWS, run.rows.size());
    assertEquals(0, run.counter(LlapIOCounters.CACHE_HIT_BYTES));
    assertEquals(0, run.counter(LlapIOCounters.CACHE_MISS_BYTES));
    for (MemoryBuffer b : run.buffers) {
      assertFalse(((LlapAllocatorBuffer) b).isLocked());
    }
  }

  /** findLeafIndexes returns a column's leaf ordinal, which a preceding nested group shifts. */
  @Test
  public void testProjectedLeavesSkipsPrecedingNestedGroup() {
    /*
     * File schema: struct nested { a, b }, x. Column chunks are in leaf order — nested.a,
     * nested.b, x — so x's top-level ordinal (1) diverges from its leaf ordinal (2); the
     * method must return the leaf ordinal.
     */
    MessageType fileSchema = Types.buildMessage()
        .requiredGroup()
            .required(PrimitiveTypeName.INT32).named("a")
            .required(PrimitiveTypeName.INT32).named("b")
        .named("nested")
        .required(PrimitiveTypeName.INT32).named("x")
        .named("file_schema");
    MessageType requested = Types.buildMessage()
        .required(PrimitiveTypeName.INT32).named("x")
        .named("requested");

    int[] leaves = ParquetEncodedDataReader.findLeafIndexes(requested, fileSchema);

    // x sits at leaf index 2 (nested.a=0, nested.b=1, x=2), not at its top-level ordinal 1.
    assertArrayEquals(new int[] {2}, leaves);
  }

  /** findLeafIndexes drops a requested field the file schema does not have rather than throwing. */
  @Test
  public void testProjectedLeavesMissingFieldSkipped() {
    // File schema: a, b. Requested: a, missing. The method must resolve a and drop the
    // unknown field silently rather than returning a placeholder or throwing.
    MessageType fileSchema = Types.buildMessage()
        .required(PrimitiveTypeName.INT32).named("a")
        .required(PrimitiveTypeName.INT32).named("b")
        .named("file_schema");
    MessageType requested = Types.buildMessage()
        .required(PrimitiveTypeName.INT32).named("a")
        .required(PrimitiveTypeName.INT32).named("missing")
        .named("requested");

    // Only a is present in the file schema (leaf 0); "missing" contributes nothing.
    assertArrayEquals(new int[] {0},
        ParquetEncodedDataReader.findLeafIndexes(requested, fileSchema));
  }

  /** findLeafIndexes resolves a requested field to the top-level column, not to a nested namesake. */
  @Test
  public void testProjectedLeavesIgnoresNestedFieldOfTheSameName() {
    // File schema: struct s { id }, id. Both leaves end in "id", but only the second one is the
    // column that was requested; s.id is a leaf of a group this reader does not project at all.
    MessageType fileSchema = Types.buildMessage()
        .requiredGroup()
            .required(PrimitiveTypeName.INT32).named("id")
        .named("s")
        .required(PrimitiveTypeName.INT32).named("id")
        .named("file_schema");
    MessageType requested = Types.buildMessage()
        .required(PrimitiveTypeName.INT32).named("id")
        .named("requested");

    assertArrayEquals(new int[] {1},
        ParquetEncodedDataReader.findLeafIndexes(requested, fileSchema));
  }

  /**
   * A row-lineage projection must decline: this pipeline cannot fill the slot, and the -1 it would
   * leave is the sentinel HiveBatchIterator reads as "synthesize the id", so the query would answer
   * with plausible wrong ids. Only reachable once HIVE-30103 lands.
   */
  @Test
  public void testRowLineageProjectionDeclined() throws Exception {
    for (VirtualColumn lineageColumn : new VirtualColumn[] {
        VirtualColumn.ROW_LINEAGE_ID, VirtualColumn.LAST_UPDATED_SEQUENCE_NUMBER}) {
      assertNull("expected a fallback for " + lineageColumn.getName(),
          readPipelineFor(withNeededVirtualColumn(jobConf(COLUMNS, TYPES, 0, 3), lineageColumn)));
    }
    // Control: the same projection without the virtual column is served natively, so the declines
    // above are attributable to the lineage column.
    assertNotNull(readPipelineFor(jobConf(COLUMNS, TYPES, 0, 3)));
  }

  /**
   * An interrupted footer read fails the split instead of falling back: the fragment is being
   * killed, and the fallback would only restart the read on the stock reader. The caller gets the
   * very exception that was thrown, with the interrupt flag set again for a wrapper that consumed
   * it; once the limit is reached, HiveInputFormat recognizes it with the same JavaUtils.isInterrupt.
   */
  @Test
  public void testInterruptedFooterReadIsNotAFallback() {
    IOException[] interrupts = {
        new InterruptedIOException("interrupted"),
        new ClosedByInterruptException(),
        new IOException("wrapped", new InterruptedException("interrupted"))};
    for (IOException interrupt : interrupts) {
      try {
        IOException thrown = assertThrows("expected no fallback for " + interrupt, IOException.class,
            () -> readPipelineWithFailedFooter(interrupt));
        assertSame(interrupt, thrown);
        assertTrue("interrupt flag not restored for " + interrupt, Thread.currentThread().isInterrupted());
      } finally {
        Thread.interrupted();
      }
    }
  }

  /** Whatever the footer read fails with, a thread that has been interrupted does not fall back. */
  @Test
  public void testFailedFooterReadOnAnInterruptedThreadIsNotAFallback() {
    IOException failure = new IOException("failed");
    Thread.currentThread().interrupt();
    try {
      assertSame(failure, assertThrows(IOException.class, () -> readPipelineWithFailedFooter(failure)));
      assertTrue("interrupt flag not kept", Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  /**
   * Control for the two above: a footer read that fails on its own still falls back, a socket
   * timeout included, though it is an InterruptedIOException.
   */
  @Test
  public void testFailedFooterReadFallsBack() throws Exception {
    for (IOException failure : new IOException[] {
        new IOException("failed"), new SocketTimeoutException("timed out")}) {
      assertNull("expected a fallback for " + failure, readPipelineWithFailedFooter(failure));
      assertFalse("interrupt flag set for " + failure, Thread.currentThread().isInterrupted());
    }
  }

  /** Runs the producer on a split whose footer read throws {@code failure}. */
  private ReadPipeline readPipelineWithFailedFooter(IOException failure) throws Exception {
    JobConf job = jobConf(COLUMNS, TYPES, 0, 3);
    job.setClass("fs." + FailingStatusFileSystem.SCHEME + ".impl", FailingStatusFileSystem.class,
        FileSystem.class);
    job.setBoolean("fs." + FailingStatusFileSystem.SCHEME + ".impl.disable.cache", true);
    FailingStatusFileSystem.failure = failure;
    try {
      Path failing = new Path(FailingStatusFileSystem.SCHEME, null, file.toUri().getPath());
      return readPipelineFor(job, new FileSplit(failing, 0, fileLength, (String[]) null));
    } finally {
      FailingStatusFileSystem.failure = null;
    }
  }

  /** Runs the producer's split-admission decision; null means the split was declined. */
  private ReadPipeline readPipelineFor(JobConf job) throws IOException {
    return readPipelineFor(job, wholeFile());
  }

  private ReadPipeline readPipelineFor(JobConf job, FileSplit split) throws IOException {
    ParquetColumnVectorProducer producer =
        new ParquetColumnVectorProducer(ledger, ledger, daemonConf, CACHE_METRICS, IO_METRICS);
    return producer.createReadPipeline(new CapturingConsumer(), split,
        includes(ColumnProjectionUtils.getReadColumnIDs(job)), null,
        new QueryFragmentCounters(job, new TezCounters()), null, null, null, null, job, null);
  }

  /**
   * A local filesystem whose getFileStatus throws {@link #failure}. The footer read starts with it,
   * for the file key and for the length alike, so this fails the footer read before any byte is read.
   */
  public static final class FailingStatusFileSystem extends RawLocalFileSystem {
    static final String SCHEME = "failingstatus";
    static volatile IOException failure;

    @Override
    public URI getUri() {
      return URI.create(SCHEME + ":///");
    }

    @Override
    public FileStatus getFileStatus(Path path) throws IOException {
      IOException toThrow = failure;
      if (toThrow != null) {
        throw toThrow;
      }
      return super.getFileStatus(path);
    }
  }

  /**
   * Re-plans the job with one needed virtual column. Rebuilt rather than mutated: both
   * {@link VectorizedRowBatchCtx#init} overloads hardcode an empty needed-virtual-column array, so
   * the ctx {@link #mapWorkFor} produces cannot express one.
   */
  private static JobConf withNeededVirtualColumn(JobConf job, VirtualColumn vc) {
    VectorizedRowBatchCtx dataOnly = Utilities.getMapWork(job).getVectorizedRowBatchCtx();
    String[] names = ArrayUtils.add(dataOnly.getRowColumnNames(), vc.getName());
    TypeInfo[] types = ArrayUtils.add(dataOnly.getRowColumnTypeInfos(), vc.getTypeInfo());
    DataTypePhysicalVariation[] variations =
        ArrayUtils.add(dataOnly.getRowdataTypePhysicalVariations(), DataTypePhysicalVariation.NONE);
    MapWork mapWork = new MapWork();
    mapWork.setVectorMode(true);
    mapWork.setVectorizedRowBatchCtx(new VectorizedRowBatchCtx(names, types, variations, null, 0, 1,
        new VirtualColumn[] {vc}, new String[0], null));
    Utilities.setMapWork(job, mapWork);
    return job;
  }

  // ---- fixture ----

  private static void writeFile(Path path, Configuration conf) throws IOException {
    writeFile(path, conf, UnaryOperator.identity());
  }

  private static void writeFile(Path path, Configuration conf, UnaryOperator<ExampleParquetWriter.Builder> options)
      throws IOException {
    try (ParquetWriter<Group> writer = options.apply(ExampleParquetWriter.builder(path)
        .withConf(conf)
        .withType(SCHEMA)
        .withCompressionCodec(CompressionCodecName.SNAPPY)
        .withRowGroupSize(1024L)
        .withMinRowCountForPageSizeCheck(ROWS_PER_GROUP)
        .withMaxRowCountForPageSizeCheck(ROWS_PER_GROUP))
        .build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(SCHEMA);
      for (int i = 0; i < ROWS; ++i) {
        Group g = factory.newGroup();
        g.append("id", i);
        g.append("big", bigValue(i));
        if (i % 11 != 0) {
          g.append("dec", Binary.fromConstantByteArray(ByteBuffer.allocate(4).putInt((int) decUnscaled(i)).array()));
        }
        if (i % 7 != 0) {
          g.append("name", "name-" + i);
        }
        g.append("ratio", ratio(i));
        g.append("flag", i % 3 == 0);
        writer.write(g);
      }
    }
  }

  private static long bigValue(int i) {
    return i * 1_000_003L;
  }

  private static long decUnscaled(int i) {
    return i * 125L + 1;
  }

  private static double ratio(int i) {
    return i / 8.0;
  }

  /** Values as the capturing consumer reads them back: longs for int/bigint/boolean/decimal64. */
  private static Object[] expectedRow(int i) {
    return new Object[] {
        (long) i,
        bigValue(i),
        i % 11 == 0 ? null : decUnscaled(i),
        i % 7 == 0 ? null : "name-" + i,
        ratio(i),
        i % 3 == 0 ? 1L : 0L};
  }

  private static Object[] project(Object[] row, int... cols) {
    Object[] out = new Object[cols.length];
    for (int i = 0; i < cols.length; ++i) {
      out[i] = row[cols[i]];
    }
    return out;
  }

  /**
   * A local file system that counts the status lookups and the positions read from Parquet files, one request each on
   * an object store.
   */
  public static class CountingFileSystem extends RawLocalFileSystem {
    static final AtomicInteger STATUS_LOOKUPS = new AtomicInteger();
    static final AtomicInteger SEEKS = new AtomicInteger();

    static void reset() {
      STATUS_LOOKUPS.set(0);
      SEEKS.set(0);
    }

    @Override
    public FileStatus getFileStatus(Path path) throws IOException {
      STATUS_LOOKUPS.incrementAndGet();
      return super.getFileStatus(path);
    }

    @Override
    protected CompletableFuture<FSDataInputStream> openFileWithOptions(Path path, OpenFileParameters parameters)
        throws IOException {
      return super.openFileWithOptions(path, parameters).thenApply(stream -> new FSDataInputStream(stream) {
        @Override
        public void seek(long position) throws IOException {
          SEEKS.incrementAndGet();
          super.seek(position);
        }
      });
    }
  }

  private static FileSplit wholeFile() {
    return new FileSplit(file, 0, fileLength, (String[]) null);
  }

  private static long projectedChunkBytes(int... fileCols) {
    long total = 0;
    for (BlockMetaData block : footer.getBlocks()) {
      for (int c : fileCols) {
        ColumnChunkMetaData ccm = block.getColumns().get(c);
        total += ccm.getTotalSize();
      }
    }
    return total;
  }

  /** The projected bytes of the biggest row group, i.e. the most the reader can have in flight at once. */
  private static long largestRowGroupBytes(int... fileCols) {
    long largest = 0;
    for (BlockMetaData block : footer.getBlocks()) {
      long group = 0;
      for (int c : fileCols) {
        group += block.getColumns().get(c).getTotalSize();
      }
      largest = Math.max(largest, group);
    }
    return largest;
  }

  private static JobConf jobConf(String columns, String types, int... readColumnIds) throws Exception {
    JobConf job = new JobConf(daemonConf);
    job.set(IOConstants.COLUMNS, columns);
    job.set(IOConstants.COLUMNS_TYPES, types);
    List<Integer> ids = new ArrayList<>();
    for (int id : readColumnIds) {
      ids.add(id);
    }
    ColumnProjectionUtils.setReadColumns(job, ids);
    HiveConf.setVar(job, ConfVars.HIVE_VECTORIZED_INPUT_FORMAT_SUPPORTS_ENABLED,
        HiveConf.HIVE_VECTORIZED_INPUT_FORMAT_SUPPORTS_DECIMAL_64);
    // Both readers look up their VectorizedRowBatchCtx through Utilities.getMapWork, which needs
    // HIVE_VECTORIZATION_ENABLED and a PLAN path on the conf. The plan path doubles as the key of
    // the global work map, so each job gets its own and cannot pick up another test's schema.
    HiveConf.setBoolVar(job, ConfVars.HIVE_VECTORIZATION_ENABLED, true);
    HiveConf.setVar(job, ConfVars.PLAN, "//tmp/" + PLAN_ID.incrementAndGet());
    Utilities.setMapWork(job, mapWorkFor(job, DataWritableReadSupport.getColumnTypes(types)));
    return job;
  }

  private static void setSarg(JobConf job, SearchArgument sarg) {
    job.set(ConvertAstToSearchArg.SARG_PUSHDOWN, ConvertAstToSearchArg.sargToKryo(sarg));
  }

  private Run read(JobConf job, FileSplit split) throws Exception {
    return read(job, split, daemonConf, null);
  }

  private Run read(JobConf job, FileSplit split, Map<String, Object> initialDefaults) throws Exception {
    return read(job, split, daemonConf, initialDefaults);
  }

  private Run read(JobConf job, FileSplit split, Configuration readerDaemonConf) throws Exception {
    return read(job, split, readerDaemonConf, null);
  }

  /**
   * Drives one split through the native reader and checks its rows against both ground truths -
   * the Java-computed {@link #expectedRow} and the stock VectorizedParquetRecordReader - so every
   * test that reads rows gets the full A/B comparison without having to ask for it. A run that
   * errored or was stopped emits a prefix of the split rather than nothing, so its rows are checked
   * too, and only the row count is let off. The sole opt-outs are the two tests whose Hive schema is
   * not the fixture's ({@link #skipExpectedRows} / {@link #skipNonNativeParity}).
   *
   * <p>Also {@link Run#assertClean}s the run, for the same reason: a test only has to say what it is
   * about, not repeat that the reader reached the end, left no buffer locked and leaked nothing. The
   * three tests that make the read fail or stop get the resource half of that check instead.
   */
  private Run read(JobConf job, FileSplit split, Configuration readerDaemonConf,
      Map<String, Object> initialDefaults) throws Exception {
    List<Integer> projection = ColumnProjectionUtils.getReadColumnIDs(job);
    TezCounters tezCounters = new TezCounters();
    QueryFragmentCounters counters = new QueryFragmentCounters(job, tezCounters);
    CapturingConsumer downstream = new CapturingConsumer();
    List<MemoryBuffer> buffers = new ArrayList<>();
    ParquetEncodedDataConsumer edc = new ParquetEncodedDataConsumer(
        downstream, includes(projection), counters, IO_METRICS, job) {
      @Override
      protected void decodeBatch(ParquetEncodedColumnBatch batch, Consumer<ColumnVectorBatch> consumer)
          throws InterruptedException {
        for (MemoryBuffer[] col : batch.columnBuffers()) {
          Collections.addAll(buffers, col);
        }
        if (failDecode) {
          throw new IllegalStateException("decode failed");
        }
        if (failDecodeWithError) {
          throw new AssertionError("decode exploded");
        }
        super.decodeBatch(batch, consumer);
        if (++decoded == 1 && stopAfterFirstBatch) {
          reader.stop();
        }
      }
    };
    edc.setInitialDefaults(initialDefaults);
    List<long[]> reads = new ArrayList<>();
    AtomicInteger opens = new AtomicInteger();
    ParquetEncodedDataReader parquetReader = new ParquetEncodedDataReader(
        ledger, ledger, readerDaemonConf, job, split, edc, counters) {
      @Override
      FSDataInputStream openFile(FileSystem fs) throws IOException {
        opens.incrementAndGet();
        return new RecordingStream(super.openFile(fs), reads);
      }
    };
    this.reader = parquetReader;
    edc.init(parquetReader, parquetReader);
    parquetReader.readFooter();
    if (ioThread != null) {
      ioThread.submit(parquetReader).get();
    } else {
      parquetReader.call();
    }
    Run run = new Run(downstream, counters, tezCounters, buffers, reads, opens.get(), ledger);
    boolean whole = run.error == null && !stopAfterFirstBatch;
    if (!skipExpectedRows) {
      assertExpectedRows(run, job, whole);
    }
    if (!skipNonNativeParity) {
      assertParityWithNonNative(run, job, split, whole);
    }
    if (whole) {
      run.assertClean();
    } else {
      // A run that errored or was stopped is expected to be neither error-free nor done, so only the
      // resource half of assertClean applies to it. The test itself asserts what went wrong.
      ledger.assertNothingLeaked();
    }
    return run;
  }

  /**
   * Checks every emitted row against {@link #expectedRow}. Rows arrive as whole row groups, so each
   * block of ROWS_PER_GROUP is located by matching its first row against the row-group starts; that
   * keeps the expectation independent of the reader's own split/SARG planning, which is what a test
   * asserting "the pruned group was skipped" needs. A run that was stopped or errored gets the same
   * treatment, less the whole-row-groups assertion, so that its rows are checked as far as they go.
   */
  private static void assertExpectedRows(Run run, JobConf job, boolean whole) {
    List<Integer> columnIds = ColumnProjectionUtils.getReadColumnIDs(job);
    int[] projection = columnIds.stream().mapToInt(Integer::intValue).toArray();
    if (whole) {
      assertEquals("rows should arrive as whole row groups", 0, run.rows.size() % ROWS_PER_GROUP);
    }
    for (int offset = 0; offset < run.rows.size(); offset += ROWS_PER_GROUP) {
      int firstRow = rowGroupStartOf(run.rows.get(offset), projection);
      int rows = Math.min(ROWS_PER_GROUP, run.rows.size() - offset);
      for (int i = 0; i < rows; ++i) {
        assertArrayEquals("row " + (firstRow + i),
            project(expectedRow(firstRow + i), projection), run.rows.get(offset + i));
      }
    }
  }

  private static int rowGroupStartOf(Object[] firstRow, int[] projection) {
    for (int group = 0; group < ROW_GROUPS; ++group) {
      int candidate = group * ROWS_PER_GROUP;
      if (Arrays.equals(project(expectedRow(candidate), projection), firstRow)) {
        return candidate;
      }
    }
    throw new AssertionError(
        "emitted block starts at no row group: " + Arrays.toString(firstRow));
  }

  // ---- parity: compare native rows against the stock VectorizedParquetRecordReader ----
  //
  // The second of the two ground truths read(...) checks every run against. expectedRow(i) is
  // computed in Java, so it catches a reader that returns the wrong values; this one is what parquet's
  // own decode (driven through VectorizedParquetRecordReader) returns for the same file, JobConf and
  // split, so it also catches the case where encode and decode drift together - and it covers the
  // row-group planning, since the stock reader applies the split bounds and the SARG itself.

  /** Reads the same (JobConf, FileSplit) via VectorizedParquetRecordReader, returning rows in projection order. */
  private static List<Object[]> readNonNative(JobConf job, FileSplit split) throws Exception {
    // The vectorized plan jobConf() installed is what makes both readers agree on the batch shape.
    JobConf mrJob = new JobConf(job);
    try (VectorizedParquetRecordReader mrReader = new VectorizedParquetRecordReader(split, mrJob)) {
      return drain(mrReader, ColumnProjectionUtils.getReadColumnIDs(mrJob));
    }
  }

  /** Reads as the stock reader does in a daemon, through its LLAP caches with the daemon's configuration. */
  private List<Object[]> readNonNative(JobConf job, FileSplit split, Configuration cacheConf) throws Exception {
    return readNonNative(job, split, new MetadataCache(allocator, null, policy, false, CACHE_METRICS),
        new DataCache() {
          @Override
          public DiskRangeList getFileData(Object fileKey, DiskRangeList range, long baseOffset,
              DiskRangeListFactory factory, BooleanRef gotAllData) {
            return cache.getFileData(fileKey, range, baseOffset, factory, null, gotAllData);
          }

          @Override
          public long[] putFileData(Object fileKey, DiskRange[] ranges, MemoryBuffer[] data, long baseOffset) {
            return putFileData(fileKey, ranges, data, baseOffset, null);
          }

          @Override
          public long[] putFileData(Object fileKey, DiskRange[] ranges, MemoryBuffer[] data, long baseOffset,
              CacheTag tag) {
            return cache.putFileData(fileKey, ranges, data, baseOffset, Priority.NORMAL, null, tag);
          }

          @Override
          public void releaseBuffer(MemoryBuffer buffer) {
            cache.decRefBuffer(buffer);
          }

          @Override
          public void reuseBuffer(MemoryBuffer buffer) {
            assertTrue(cache.incRefBuffer(buffer));
          }

          @Override
          public Allocator getAllocator() {
            return allocator;
          }

          @Override
          public Allocator.BufferObjectFactory getDataBufferFactory() {
            return LlapDataBuffer::new;
          }
        }, cacheConf);
  }

  private static List<Object[]> readNonNative(JobConf job, FileSplit split, FileMetadataCache metadataCache,
      DataCache dataCache, Configuration cacheConf) throws Exception {
    JobConf mrJob = new JobConf(job);
    try (VectorizedParquetRecordReader mrReader =
        new VectorizedParquetRecordReader(split, mrJob, metadataCache, dataCache, cacheConf)) {
      return drain(mrReader, ColumnProjectionUtils.getReadColumnIDs(mrJob));
    }
  }

  /**
   * Reads the split with the stock reader and this test's cache behind it, which is the fallback
   * path a split the native reader declines takes: {@link LlapCacheAwareFs} stands between parquet
   * and the file, splits parquet's positioned reads along the registered column-chunk boundaries,
   * serves what the cache has and caches what it had to read.
   */
  private List<Object[]> readThroughCacheAwareFs(JobConf job, FileSplit split) throws Exception {
    JobConf mrJob = new JobConf(job);
    try (VectorizedParquetRecordReader mrReader = new VectorizedParquetRecordReader(
        split, mrJob, daemonMetadataCache(), new LedgerDataCache(ledger), daemonConf)) {
      return drain(mrReader, ColumnProjectionUtils.getReadColumnIDs(mrJob));
    }
  }

  private static List<Object[]> drain(VectorizedParquetRecordReader mrReader,
      List<Integer> colsToInclude) throws IOException {
    List<Object[]> rows = new ArrayList<>();
    VectorizedRowBatch batch = mrReader.createValue();
    while (mrReader.next(NullWritable.get(), batch)) {
      for (int r = 0; r < batch.size; ++r) {
        Object[] row = new Object[colsToInclude.size()];
        for (int i = 0; i < colsToInclude.size(); ++i) {
          row[i] = CapturingConsumer.value(batch.cols[colsToInclude.get(i)], r);
        }
        rows.add(row);
      }
    }
    return rows;
  }

  /**
   * The footer cache the daemon injects into a cache-only input format. The fallback reader needs
   * one before it will derive a file key at all, and so before it consults the data cache; there is
   * no getter for it, so it is taken the way the daemon hands it out.
   */
  private static FileMetadataCache daemonMetadataCache() {
    CacheProbe probe = new CacheProbe();
    LlapProxy.getIo().initCacheOnlyInputFormat(probe);
    assertNotNull(probe.metadataCache);
    return probe.metadataCache;
  }

  /** Only injectCaches is reached; initCacheOnlyInputFormat needs an InputFormat to call it on. */
  private static final class CacheProbe
      implements InputFormat<NullWritable, VectorizedRowBatch>, LlapCacheOnlyInputFormatInterface {
    private FileMetadataCache metadataCache;

    @Override
    public void injectCaches(FileMetadataCache metadataCache, DataCache dataCache,
        Configuration cacheConf) {
      this.metadataCache = metadataCache;
    }

    @Override
    public InputSplit[] getSplits(JobConf job, int numSplits) {
      throw new UnsupportedOperationException();
    }

    @Override
    public RecordReader<NullWritable, VectorizedRowBatch> getRecordReader(
        InputSplit split, JobConf job, Reporter reporter) {
      throw new UnsupportedOperationException();
    }
  }

  /**
   * The {@link DataCache} face of the test's {@link Ledger}, as the daemon's GenericDataCache is of
   * its own caches. This is what puts the fallback reader on the very cache the native reader uses,
   * which is the whole point of the two interop tests - and it keeps the fallback reader's buffers
   * under the same accounting, so {@link Ledger#assertNothingLeaked} covers them too.
   */
  private static final class LedgerDataCache implements DataCache, BufferObjectFactory {
    private final Ledger ledger;

    LedgerDataCache(Ledger ledger) {
      this.ledger = ledger;
    }

    @Override
    public DiskRangeList getFileData(Object fileKey, DiskRangeList range, long baseOffset,
        DiskRangeListFactory factory, BooleanRef gotAllData) {
      return ledger.getFileData(fileKey, range, baseOffset, factory, null, gotAllData);
    }

    @Override
    public long[] putFileData(Object fileKey, DiskRange[] ranges, MemoryBuffer[] data,
        long baseOffset) {
      return putFileData(fileKey, ranges, data, baseOffset, null);
    }

    @Override
    public long[] putFileData(Object fileKey, DiskRange[] ranges, MemoryBuffer[] data,
        long baseOffset, CacheTag tag) {
      return ledger.putFileData(fileKey, ranges, data, baseOffset, Priority.NORMAL, null, tag);
    }

    @Override
    public void releaseBuffer(MemoryBuffer buffer) {
      ledger.decRefBuffer(buffer);
    }

    @Override
    public void reuseBuffer(MemoryBuffer buffer) {
      assertTrue("buffer could not be reused: " + buffer, ledger.incRefBuffer(buffer));
    }

    @Override
    public Allocator getAllocator() {
      return ledger.getAllocator();
    }

    @Override
    public BufferObjectFactory getDataBufferFactory() {
      return this;
    }

    @Override
    public MemoryBuffer create() {
      return new LlapDataBuffer();
    }
  }

  /**
   * Builds the MapWork/VectorizedRowBatchCtx pair VectorizedParquetRecordReader consults, matching
   * the physical variation the native path picks (DECIMAL_64 for decimal columns up to precision 18)
   * so both readers emit the same ColumnVector shape.
   */
  private static MapWork mapWorkFor(JobConf job, List<TypeInfo> types) throws Exception {
    List<String> names = DataWritableReadSupport.getColumnNames(job.get(IOConstants.COLUMNS));
    StructTypeInfo rowType = (StructTypeInfo) TypeInfoFactory.getStructTypeInfo(names, types);
    StructObjectInspector rowInspector = new ArrayWritableObjectInspector(rowType);
    VectorizedRowBatchCtx rbCtx = new VectorizedRowBatchCtx();
    rbCtx.init(rowInspector, new String[0]);
    rbCtx.setRowDataTypePhysicalVariations(planVariations(types));
    MapWork mapWork = new MapWork();
    mapWork.setVectorMode(true);
    mapWork.setVectorizedRowBatchCtx(rbCtx);
    return mapWork;
  }

  /**
   * The physical variations the Vectorizer gives the table's columns: DECIMAL_64 for decimals up to precision 18,
   * unless {@link #planDecimal64} is off, as for a table with a partition whose format does not support it.
   */
  private static DataTypePhysicalVariation[] planVariations(List<TypeInfo> types) {
    DataTypePhysicalVariation[] variations = new DataTypePhysicalVariation[types.size()];
    for (int i = 0; i < types.size(); ++i) {
      variations[i] = planDecimal64 && types.get(i) instanceof DecimalTypeInfo dti
              && dti.precision() <= TypeDescription.MAX_DECIMAL64_PRECISION
          ? DataTypePhysicalVariation.DECIMAL_64
          : DataTypePhysicalVariation.NONE;
    }
    return variations;
  }

  /**
   * Reads the same (job, split) with VectorizedParquetRecordReader and asserts row-by-row equality.
   * A run that was stopped or errored emits a prefix of the split, so only its row count is let off:
   * the rows it did emit still have to match parquet's, and there cannot be more of them.
   */
  private static void assertParityWithNonNative(Run run, JobConf job, FileSplit split, boolean whole)
      throws Exception {
    List<Object[]> stock = readNonNative(job, split);
    if (whole) {
      assertEquals("row count differs from parquet", stock.size(), run.rows.size());
    } else {
      assertTrue("more rows than parquet found: " + run.rows.size() + " > " + stock.size(),
          run.rows.size() <= stock.size());
    }
    for (int i = 0; i < run.rows.size(); ++i) {
      assertArrayEquals("row " + i + " differs from parquet", stock.get(i), run.rows.get(i));
    }
  }


  /**
   * Records every range of every vectored read as {offset, length} and how many batches had been
   * decoded when the request went out; can fail the first range of the first request.
   */
  private final class RecordingStream extends FSDataInputStream {
    private final List<long[]> reads;
    private boolean first = true;

    RecordingStream(FSDataInputStream delegate, List<long[]> reads) {
      super(delegate);
      this.reads = reads;
    }

    /** Reports the wrapped stream's capabilities, less the ones this test suppresses. */
    @Override
    public boolean hasCapability(String capability) {
      if (unslicedBuffers && StreamCapabilities.VECTOREDIO_BUFFERS_SLICED.equals(capability)) {
        return false;
      }
      return super.hasCapability(capability);
    }

    @Override
    public void readVectored(List<? extends FileRange> ranges, IntFunction<ByteBuffer> allocate)
        throws IOException {
      recordRanges(ranges);
      if (positionedRangeBuffers) {
        fulfillAtNonZeroPosition(ranges);
      } else if (inlineRanges) {
        fulfillInline(ranges);
      } else {
        super.readVectored(ranges, allocate);
        deferCompletion(ranges);
      }
      injectFailure(ranges);
    }

    @Override
    public void readVectored(List<? extends FileRange> ranges, IntFunction<ByteBuffer> allocate,
        java.util.function.Consumer<ByteBuffer> release) throws IOException {
      recordRanges(ranges);
      if (positionedRangeBuffers) {
        fulfillAtNonZeroPosition(ranges);
      } else if (inlineRanges) {
        fulfillInline(ranges);
      } else {
        super.readVectored(ranges, allocate, release);
        deferCompletion(ranges);
      }
      injectFailure(ranges);
    }

    /**
     * Keeps every range's future pending until someone waits on it, however quickly the local
     * filesystem's pool thread finished the read behind it. A remote store's reads are still in
     * flight when readVectored returns; the local filesystem's usually are, but not always, and a
     * read that has already landed by the time the reader looks makes it take the stream for an
     * inline one and drop the lookahead the tests here count on.
     */
    private void deferCompletion(List<? extends FileRange> ranges) {
      for (FileRange range : ranges) {
        range.setData(new CompletedOnWait(range.getData()));
      }
    }

    /**
     * Hands each range back as a window into a larger buffer: the bytes sit {@link #RANGE_PAD} in,
     * surrounded by {@link #RANGE_POISON}, with position and limit marking them. Nothing in
     * readVectored's contract rules this out, and a reader that assumes position zero picks up the
     * padding instead of the data.
     */
    private void fulfillAtNonZeroPosition(List<? extends FileRange> ranges) throws IOException {
      for (FileRange range : ranges) {
        byte[] backing = new byte[RANGE_PAD + range.getLength() + RANGE_PAD];
        Arrays.fill(backing, RANGE_POISON);
        readFully(range.getOffset(), backing, RANGE_PAD, range.getLength());
        ByteBuffer data = ByteBuffer.wrap(backing);
        data.position(RANGE_PAD);
        data.limit(RANGE_PAD + range.getLength());
        CompletableFuture<ByteBuffer> done = new CompletableFuture<>();
        done.complete(data);
        range.setData(done);
      }
    }

    /**
     * Reads every range on the calling thread, so each future is already complete by the time
     * readVectored returns. That is what a filesystem with no asynchronous IO of its own does - the
     * default {@code readVectored} over a plain positioned read, which is what most of Hadoop's
     * filesystems still have - and it is the case where a lookahead has nothing to overlap with.
     */
    private void fulfillInline(List<? extends FileRange> ranges) throws IOException {
      for (FileRange range : ranges) {
        byte[] bytes = new byte[range.getLength()];
        readFully(range.getOffset(), bytes);
        range.setData(CompletableFuture.completedFuture(ByteBuffer.wrap(bytes)));
      }
    }

    private void recordRanges(List<? extends FileRange> ranges) {
      for (FileRange range : ranges) {
        reads.add(new long[] {range.getOffset(), range.getLength()});
      }
      decodedAtRequest.add(decoded);
    }

    private void injectFailure(List<? extends FileRange> ranges) {
      if (first && failFirstRange) {
        CompletableFuture<ByteBuffer> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IOException("boom"));
        ranges.getFirst().setData(failed);
      }
      first = false;
    }
  }

  /** Not done until waited on; then it takes the outcome of the read it stands for. */
  private static final class CompletedOnWait extends CompletableFuture<ByteBuffer> {
    private final CompletableFuture<ByteBuffer> read;

    CompletedOnWait(CompletableFuture<ByteBuffer> read) {
      this.read = read;
    }

    @Override
    public ByteBuffer get() throws InterruptedException, ExecutionException {
      settle();
      return super.get();
    }

    @Override
    public ByteBuffer get(long timeout, TimeUnit unit)
        throws InterruptedException, ExecutionException, TimeoutException {
      settle();
      return super.get(timeout, unit);
    }

    @Override
    public ByteBuffer join() {
      settle();
      return super.join();
    }

    private void settle() {
      read.whenComplete((data, failure) -> {
        if (failure != null) {
          completeExceptionally(failure);
        } else {
          complete(data);
        }
      });
    }
  }

  /**
   * Stands between the reader and the cache to account for every buffer: allocated by the
   * reader, freed by it, accepted by the cache, or handed out as a hit.
   */
  private static final class Ledger implements LowLevelCache, BufferUsageManager, Allocator {
    private final LowLevelCacheImpl cache;
    private final Allocator allocator;
    private final Set<MemoryBuffer> allocated = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<MemoryBuffer> freed = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<MemoryBuffer> accepted = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<MemoryBuffer> hits = Collections.newSetFromMap(new IdentityHashMap<>());
    /** Inserts its own copy of every range first, so the reader's put collides. */
    boolean collide;
    /** The key the readers derived, so a test can reach into the cache the way they filled it. */
    Object lastFileKey;

    Ledger(LowLevelCacheImpl cache) {
      this.cache = cache;
      this.allocator = cache.getAllocator();
    }

    @Override
    public DiskRangeList getFileData(Object fileKey, DiskRangeList range, long baseOffset,
        DiskRangeListFactory factory, LowLevelCacheCounters qfCounters, BooleanRef gotAllData) {
      DiskRangeList result = cache.getFileData(fileKey, range, baseOffset, factory, qfCounters, gotAllData);
      for (DiskRangeList r = result; r != null; r = r.next) {
        if (r.hasData()) {
          hits.add(((CacheChunk) r).getBuffer());
        }
      }
      return result;
    }

    @Override
    public long[] putFileData(Object fileKey, DiskRange[] ranges, MemoryBuffer[] chunks, long baseOffset,
        Priority priority, LowLevelCacheCounters qfCounters, CacheTag tag) {
      lastFileKey = fileKey;
      if (collide) {
        MemoryBuffer[] copies = new MemoryBuffer[chunks.length];
        for (int i = 0; i < chunks.length; ++i) {
          MemoryBuffer[] one = new MemoryBuffer[1];
          allocator.allocateMultiple(one, ranges[i].getLength(), LlapDataBuffer::new);
          ByteBuffer src = chunks[i].getByteBufferRaw().duplicate();
          src.limit(src.position() + ranges[i].getLength());
          ByteBuffer dest = one[0].getByteBufferRaw();
          dest.limit(dest.position() + ranges[i].getLength());
          dest.duplicate().put(src);
          copies[i] = one[0];
        }
        cache.putFileData(fileKey, ranges, copies, baseOffset, priority, qfCounters, tag);
        cache.decRefBuffers(Arrays.asList(copies));
      }
      long[] result = cache.putFileData(fileKey, ranges, chunks, baseOffset, priority, qfCounters, tag);
      for (MemoryBuffer b : chunks) {
        if (allocated.contains(b)) {
          accepted.add(b);
        }
      }
      return result;
    }

    @Override
    public void notifyEvicted(MemoryBuffer buffer) {
      cache.notifyEvicted(buffer);
    }

    @Override
    public long markBuffersForProactiveEviction(Predicate<CacheTag> predicate, boolean isInstantDeallocation) {
      return cache.markBuffersForProactiveEviction(predicate, isInstantDeallocation);
    }

    @Override
    public Allocator getAllocator() {
      return this;
    }

    @Override
    public void decRefBuffer(MemoryBuffer buffer) {
      cache.decRefBuffer(buffer);
    }

    @Override
    public void decRefBuffers(List<MemoryBuffer> buffers) {
      cache.decRefBuffers(buffers);
    }

    @Override
    public boolean incRefBuffer(MemoryBuffer buffer) {
      // A raw allocation handed to the batch this way is freed by the cache on its last decref.
      if (allocated.contains(buffer)) {
        accepted.add(buffer);
      }
      return cache.incRefBuffer(buffer);
    }

    @Override
    public void allocateMultiple(MemoryBuffer[] dest, int size) {
      allocator.allocateMultiple(dest, size);
      Collections.addAll(allocated, dest);
    }

    @Override
    public void allocateMultiple(MemoryBuffer[] dest, int size, BufferObjectFactory factory) {
      allocator.allocateMultiple(dest, size, factory);
      Collections.addAll(allocated, dest);
    }

    @Override
    public MemoryBuffer createUnallocated() {
      return allocator.createUnallocated();
    }

    @Override
    public void deallocate(MemoryBuffer buffer) {
      freed.add(buffer);
      allocator.deallocate(buffer);
    }

    @Override
    public boolean isDirectAlloc() {
      return allocator.isDirectAlloc();
    }

    @Override
    public int getMaxAllocation() {
      return allocator.getMaxAllocation();
    }

    void assertNothingLeaked() {
      Set<MemoryBuffer> raw = Collections.newSetFromMap(new IdentityHashMap<>());
      raw.addAll(allocated);
      raw.removeAll(freed);
      raw.removeAll(accepted);
      assertTrue("raw allocations never freed nor cached: " + raw, raw.isEmpty());
      Set<MemoryBuffer> both = Collections.newSetFromMap(new IdentityHashMap<>());
      both.addAll(freed);
      both.retainAll(accepted);
      assertTrue("cache-owned buffers raw-freed: " + both, both.isEmpty());
      for (MemoryBuffer b : allocated) {
        assertFalse("still locked: " + b, ((LlapAllocatorBuffer) b).isLocked());
      }
      for (MemoryBuffer b : hits) {
        assertFalse("hit still locked: " + b, ((LlapAllocatorBuffer) b).isLocked());
      }
    }
  }

  private static final class Run {
    final List<Object[]> rows;
    final List<Integer> batchSizes;
    final ColumnVector[] firstBatchCols;
    final boolean done;
    final Throwable error;
    final QueryFragmentCounters fragmentCounters;
    final TezCounters counters;
    final List<MemoryBuffer> buffers;
    final List<long[]> reads;
    /** How many times the reader opened the file. */
    final int opens;
    final Ledger ledger;

    Run(CapturingConsumer c, QueryFragmentCounters fragmentCounters, TezCounters counters,
        List<MemoryBuffer> buffers, List<long[]> reads, int opens, Ledger ledger) {
      this.rows = c.rows;
      this.batchSizes = c.batchSizes;
      this.firstBatchCols = c.firstBatchCols;
      this.done = c.done;
      this.error = c.error;
      this.fragmentCounters = fragmentCounters;
      this.counters = counters;
      this.buffers = buffers;
      this.reads = reads;
      this.opens = opens;
      this.ledger = ledger;
    }

    long counter(LlapIOCounters counter) {
      return counters.findCounter(counter).getValue();
    }

    void assertClean() {
      assertNull(error == null ? null : error.toString(), error);
      assertTrue("setDone not reached", done);
      for (MemoryBuffer b : buffers) {
        assertFalse(b.toString(), ((LlapAllocatorBuffer) b).isLocked());
      }
      ledger.assertNothingLeaked();
    }
  }

  private static final class CapturingConsumer implements Consumer<ColumnVectorBatch> {
    final List<Object[]> rows = new ArrayList<>();
    final List<Integer> batchSizes = new ArrayList<>();
    ColumnVector[] firstBatchCols;
    boolean done;
    Throwable error;

    @Override
    public void consumeData(ColumnVectorBatch cvb) {
      if (firstBatchCols == null) {
        firstBatchCols = cvb.cols.clone();
      }
      batchSizes.add(cvb.size);
      for (int r = 0; r < cvb.size; ++r) {
        Object[] row = new Object[cvb.cols.length];
        for (int c = 0; c < cvb.cols.length; ++c) {
          row[c] = value(cvb.cols[c], r);
        }
        rows.add(row);
      }
    }

    private static Object value(ColumnVector cv, int r) {
      int ix = cv.isRepeating ? 0 : r;
      if (!cv.noNulls && cv.isNull[ix]) {
        return null;
      }
      if (cv instanceof LongColumnVector l) {
        return l.vector[ix];
      }
      if (cv instanceof DoubleColumnVector d) {
        return d.vector[ix];
      }
      if (cv instanceof BytesColumnVector b) {
        return b.toString(ix);
      }
      if (cv instanceof DecimalColumnVector d) {
        // The unscaled value a Decimal64ColumnVector holds, so the two variations compare alike.
        return d.vector[ix].serialize64(d.scale);
      }
      throw new AssertionError("Unexpected vector " + cv.getClass());
    }

    @Override
    public void setDone() {
      done = true;
    }

    @Override
    public void setError(Throwable t) {
      error = t;
    }
  }

  /** Only getPhysicalColumnIds is consulted by the Parquet pipeline. */
  private static Includes includes(List<Integer> physicalColumnIds) {
    return new Includes() {
      @Override
      public List<Integer> getPhysicalColumnIds() {
        return physicalColumnIds;
      }

      @Override
      public List<Integer> getReaderLogicalColumnIds() {
        return physicalColumnIds;
      }

      @Override
      public List<Integer> getLogicalOrderedColumnIds() {
        return physicalColumnIds;
      }

      @Override
      public boolean[] generateFileIncludes(TypeDescription fileSchema) {
        throw new UnsupportedOperationException();
      }

      @Override
      public TypeDescription[] getBatchReaderTypes(TypeDescription fileSchema) {
        throw new UnsupportedOperationException();
      }

      @Override
      public String[] getOriginalColumnNames(TypeDescription fileSchema) {
        throw new UnsupportedOperationException();
      }

      @Override
      public String getQueryId() {
        return "test-query";
      }

      @Override
      public boolean isProbeDecodeEnabled() {
        return false;
      }

      @Override
      public byte getProbeMjSmallTablePos() {
        return -1;
      }

      @Override
      public String getProbeCacheKey() {
        return null;
      }

      @Override
      public String getProbeColName() {
        return null;
      }

      @Override
      public int getProbeColIdx() {
        return -1;
      }
    };
  }
}
