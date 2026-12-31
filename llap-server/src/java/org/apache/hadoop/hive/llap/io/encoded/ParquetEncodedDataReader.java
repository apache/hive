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

import static org.apache.hadoop.fs.Options.OpenFileOptions.FS_OPTION_OPENFILE_LENGTH;

import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FutureDataInputStreamBuilder;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.io.Allocator;
import org.apache.hadoop.hive.common.io.Allocator.BufferObjectFactory;
import org.apache.hadoop.hive.common.io.CacheTag;
import org.apache.hadoop.hive.common.io.DataCache.BooleanRef;
import org.apache.hadoop.hive.common.io.DiskRange;
import org.apache.hadoop.hive.common.io.DiskRangeList;
import org.apache.hadoop.hive.common.io.FileMetadataCache;
import org.apache.hadoop.hive.common.io.encoded.MemoryBuffer;
import org.apache.hadoop.hive.common.io.encoded.MemoryBufferOrBuffers;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.llap.ConsumerFeedback;
import org.apache.hadoop.hive.llap.ParquetCacheLayout;
import org.apache.hadoop.hive.llap.LlapHiveUtils;
import org.apache.hadoop.hive.llap.cache.BufferUsageManager;
import org.apache.hadoop.hive.llap.cache.LlapDataBuffer;
import org.apache.hadoop.hive.llap.cache.LowLevelCache;
import org.apache.hadoop.hive.llap.cache.LowLevelCache.Priority;
import org.apache.hadoop.hive.llap.counters.LlapIOCounters;
import org.apache.hadoop.hive.llap.counters.QueryFragmentCounters;
import org.apache.hadoop.hive.llap.io.api.LlapProxy;
import org.apache.hadoop.hive.llap.io.decode.ParquetEncodedDataConsumer;
import org.apache.hadoop.hive.ql.io.HdfsUtils;
import org.apache.hadoop.hive.ql.io.IOConstants;
import org.apache.hadoop.hive.ql.io.SyntheticFileId;
import org.apache.hadoop.hive.ql.io.orc.encoded.CacheChunk;
import org.apache.hadoop.hive.ql.io.parquet.read.DataWritableReadSupport;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetBloomFilters;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetFooterInputFromCache;
import org.apache.hadoop.hive.ql.io.orc.encoded.StoppableAllocator;
import org.apache.hadoop.hive.ql.io.parquet.ParquetRecordReaderBase;
import org.apache.hadoop.hive.ql.io.parquet.vector.VectorizedParquetRecordReader;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.functional.FutureIO;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.compat.RowGroupFilter;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopStreams;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.tez.common.CallableWithNdc;
import org.apache.tez.common.counters.TezCounters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads one Parquet split through the LLAP cache on an IO thread. Row groups whose first data
 * page falls in the split are selected and filtered by their statistics; for each one the
 * projected column chunks are looked up in the cache, the missing ranges are requested in one
 * vectored read, and the chunks are handed to the consumer to decode. The next row group's
 * request is issued before the current one is decoded so its transfer overlaps the decode, as
 * long as the two together stay within this thread's share of the cache. Every buffer in a
 * consumed batch carries exactly one ref, owned by the batch until returnData.
 */
public class ParquetEncodedDataReader extends CallableWithNdc<Void>
    implements ConsumerFeedback<ParquetEncodedColumnBatch>, TezCounterSource {
  private static final Logger LOG = LoggerFactory.getLogger(ParquetEncodedDataReader.class);

  private static final BufferObjectFactory DATA_BUFFER_FACTORY = LlapDataBuffer::new;
  // Built once: ParquetFileReader.readFooter(InputFile, filter) builds the same options on every call, and each build
  // parses the Hadoop default configuration.
  private static final ParquetReadOptions FOOTER_OPTIONS = ParquetReadOptions.builder().build();
  /**
   * Bytes read from the end of a Parquet file when looking for its footer: S3A's default readahead,
   * so the read costs no more than fetching the footer alone, and large enough to hold the footer of
   * all but very wide schemas.
   */
  private static final int FOOTER_READ_BYTES = 64 * 1024;

  private final LowLevelCache lowLevelCache;
  private final BufferUsageManager bufferManager;
  private final Configuration daemonConf;
  private final ParquetCacheLayout layout;
  private final JobConf jobConf;
  private final FileSplit split;
  private final ParquetEncodedDataConsumer consumer;
  private final QueryFragmentCounters counters;
  private final UserGroupInformation ugi;
  /** The split's real path: what the cache tag is derived from and what diagnostics name. */
  private final Path path;
  private final boolean cacheOnly;
  /** Bytes of column chunks one IO thread may hold across the row group in decode and the next. */
  private final long lookaheadBudget;
  /**
   * Latched the first time a fetch comes back with every vectored request already complete: that
   * stream read inline on this thread, so a lookahead has nothing to overlap with and only doubles
   * how much cache memory the fragment holds locked at once. Self-detected rather than read off
   * hasCapability(VECTOREDIO_*), which says nothing about asynchrony.
   */
  private boolean readsInline;

  private Object fileKey;
  private CacheTag cacheTag;
  private ParquetMetadata footer;
  private MessageType requestedSchema;
  private final AtomicBoolean isStopped = new AtomicBoolean(false);

  public ParquetEncodedDataReader(LowLevelCache lowLevelCache, BufferUsageManager bufferManager,
      Configuration daemonConf, Configuration jobConf, FileSplit split,
      ParquetEncodedDataConsumer consumer, QueryFragmentCounters counters) throws IOException {
    this.lowLevelCache = lowLevelCache;
    this.bufferManager = bufferManager;
    this.daemonConf = daemonConf;
    this.layout = new ParquetCacheLayout(bufferManager.getAllocator(), daemonConf);
    this.jobConf = (JobConf) jobConf;
    this.split = split;
    this.consumer = consumer;
    this.counters = counters;
    this.path = split.getPath();
    this.ugi = UserGroupInformation.getCurrentUser();
    this.cacheOnly = HiveConf.getBoolVar(jobConf, ConfVars.LLAP_IO_CACHE_ONLY);
    this.lookaheadBudget = HiveConf.getSizeVar(daemonConf, ConfVars.LLAP_IO_MEMORY_MAX_SIZE)
        / Math.max(1, HiveConf.getIntVar(daemonConf, ConfVars.LLAP_IO_THREADPOOL_SIZE));
  }

  /** Reads the footer once (through the LLAP footer cache when the file has a usable key). */
  public ParquetMetadata readFooter() throws IOException {
    fileKey = SyntheticFileId.fromJobConf(jobConf);
    if (fileKey == null) {
      fileKey = LlapHiveUtils.createFileIdUsingFS(path.getFileSystem(jobConf), path, daemonConf);
    }
    if (fileKey != null) {
      cacheTag = VectorizedParquetRecordReader.cacheTagOfParquetFile(path, daemonConf, jobConf);
      // Bumps METADATA_CACHE_HIT / METADATA_CACHE_MISS so the LLAP IO summary accounts for the
      // Parquet footer lookup the same way it does for ORC's file tail.
      BooleanRef cacheHit = new BooleanRef();
      // A miss opens the inode the footer is keyed on, as openFile does for the data.
      MemoryBufferOrBuffers footerData = LlapProxy.getIo().parquet().getFooterBuffersFromCache(
          HdfsUtils.getFileIdPath(path, fileKey, daemonConf), jobConf, cacheTag, fileKey, cacheHit);
      counters.incrCounter(cacheHit.value
          ? LlapIOCounters.METADATA_CACHE_HIT : LlapIOCounters.METADATA_CACHE_MISS);
      footer = readFooter(new ParquetFooterInputFromCache(footerData));
    } else {
      // Fallback path: no cache key, so we read status + footer straight from HDFS. Time both
      // under HDFS_TIME_NS to match how ORC accounts for cache-miss footer reads.
      final FileSystem fs = path.getFileSystem(jobConf);
      long hdfsStart = counters.startTimeCounter();
      final FileStatus stat = fs.getFileStatus(path);
      counters.recordHdfsTime(hdfsStart);
      InputFile inputFile = new InputFile() {
        @Override
        public SeekableInputStream newStream() throws IOException {
          return HadoopStreams.wrap(fs.open(path));
        }
        @Override
        public long getLength() {
          return stat.getLen();
        }
      };
      hdfsStart = counters.startTimeCounter();
      footer = readFooter(inputFile);
      counters.recordHdfsTime(hdfsStart);
    }
    requestedSchema = DataWritableReadSupport.getRequestedSchema(
        jobConf.getBoolean(DataWritableReadSupport.PARQUET_COLUMN_INDEX_ACCESS, false),
        DataWritableReadSupport.getColumnNames(jobConf.get(IOConstants.COLUMNS)),
        DataWritableReadSupport.getColumnTypes(jobConf.get(IOConstants.COLUMNS_TYPES)),
        footer.getFileMetaData().getSchema(), jobConf);
    return footer;
  }

  private static ParquetMetadata readFooter(InputFile file) throws IOException {
    try (SeekableInputStream in = file.newStream()) {
      return ParquetFileReader.readFooter(file, FOOTER_OPTIONS, in);
    }
  }

  /**
   * Reads the file's tail once and caches the footer from it. The last 8 bytes hold the footer length and the
   * magic, and the footer itself is almost always inside the same range, so a miss costs one read rather than a
   * 4 byte read followed by the footer.
   */
  public static MemoryBufferOrBuffers readAndCacheFooter(Path path, Configuration conf, @Nullable CacheTag tag,
      FileMetadataCache metadataCache, @Nullable Object fileKey) throws IOException {
    final FileSystem fs = path.getFileSystem(conf);
    final FutureDataInputStreamBuilder builder = fs.openFile(path);
    final long length;
    if (fileKey instanceof SyntheticFileId syntheticKey) {
      // A synthetic key holds the file's length, so the read needs no status lookup, which is a HEAD on S3A.
      length = syntheticKey.getLength();
      builder.optLong(FS_OPTION_OPENFILE_LENGTH, length);
    } else {
      // Other keys, such as an HDFS inode id, hold no length, so the status supplies it.
      length = fs.getFileStatus(path).getLen();
    }
    // The checks of ParquetFileReader.readFooter, before anything is cached: the length here, the tail once read.
    if (length < ParquetFileWriter.MAGIC.length + ParquetFooterInputFromCache.TAIL_LENGTH) {
      throw new IOException(path + " is not a Parquet file (length is too low: " + length + ")");
    }

    // To avoid reading the footer twice, we will cache it first and then read from cache.
    // Parquet calls protobuf methods directly on the stream and we can't get bytes after the fact.
    FSDataInputStream in = FutureIO.awaitFuture(builder.build());
    try (SeekableInputStream stream = HadoopStreams.wrap(in)) {
      int tailLength = (int) Math.min(length, FOOTER_READ_BYTES);
      byte[] tail = new byte[tailLength];
      stream.seek(length - tailLength);
      stream.readFully(tail);
      int footerLength = footerLength(path, length, tail);
      int footerStart = tailLength - ParquetFooterInputFromCache.TAIL_LENGTH - footerLength;

      LOG.debug("Caching the footer of length {} for {}", footerLength, fileKey);
      // Note: we don't pass in isStopped here - this is not on an IO thread.
      MemoryBufferOrBuffers footerData;
      if (footerStart >= 0) {
        footerData = metadataCache.putFileMetadata(fileKey, footerLength,
            new ByteArrayInputStream(tail, footerStart, footerLength), tag, null);
      } else {
        // A footer larger than the hint; read it on its own rather than growing the tail read.
        stream.seek(length - ParquetFooterInputFromCache.TAIL_LENGTH - footerLength);
        footerData = metadataCache.putFileMetadata(fileKey, footerLength, stream, tag, null);
      }
      try {
        return footerData;
      } finally {
        metadataCache.decRefBuffer(footerData);
      }
    }
  }

  /**
   * Checks the magic and the footer index as ParquetFileReader.readFooter does and returns the footer length.
   * The tail holds the last tail.length bytes of a file of the given length.
   */
  private static int footerLength(Path path, long fileLength, byte[] tail) throws IOException {
    int tailLength = tail.length;
    if (!endsWith(tail, ParquetFileWriter.MAGIC) && !endsWith(tail, ParquetFileWriter.EFMAGIC)) {
      throw new IOException(path + " is not a Parquet file. Expected magic number at tail, but found "
          + Arrays.toString(Arrays.copyOfRange(tail, tailLength - ParquetFileWriter.MAGIC.length, tailLength)));
    }
    int footerLength = BytesUtils.readIntLittleEndian(tail, tailLength - ParquetFooterInputFromCache.TAIL_LENGTH);
    long footerEnd = fileLength - ParquetFooterInputFromCache.TAIL_LENGTH;
    long footerIndex = footerEnd - footerLength;
    if (footerIndex < ParquetFileWriter.MAGIC.length || footerIndex >= footerEnd) {
      throw new IOException("Corrupted Parquet file " + path + ": the footer index " + footerIndex
          + " is not within the file");
    }
    return footerLength;
  }

  /** Whether the tail ends with the magic, compared in place. */
  private static boolean endsWith(byte[] tail, byte[] magic) {
    return Arrays.equals(tail, tail.length - magic.length, tail.length, magic, 0, magic.length);
  }

  @Override
  protected Void callInternal() throws IOException, InterruptedException {
    return ugi.doAs((PrivilegedExceptionAction<Void>) () -> {
      long startTime = counters.startTimeCounter();
      try {
        performDataRead();
        consumer.setDone();
      } catch (Throwable t) {
        // Throwable, not Exception: an OutOfMemoryError or a failed assertion from the allocation
        // and decode path would otherwise escape without ever reaching the consumer, which then
        // waits for a setDone that is not coming.
        // A shutdown-triggered InterruptedException must not be silently reported as an ordinary
        // consumer error: preserve the interrupt on the thread so any caller sees it.
        if (t instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        consumer.setError(t);
      } finally {
        counters.incrWallClockCounter(LlapIOCounters.TOTAL_IO_TIME_NS, startTime);
      }
      return null;
    });
  }

  private void performDataRead() throws IOException, InterruptedException {
    // The LLAP IO summary keys off TABLE / FILE / STRIPES; set them the same way ORC does so a
    // native Parquet fragment shows up in the summary with the same fields populated.
    if (cacheTag != null) {
      counters.setDesc(QueryFragmentCounters.Desc.TABLE, cacheTag.getTableName());
    }
    counters.setDesc(QueryFragmentCounters.Desc.FILE, path
        + (fileKey == null ? "" : " (" + fileKey + ")"));

    MessageType fileSchema = footer.getFileMetaData().getSchema();
    int[] projected = findLeafIndexes(requestedSchema, fileSchema);
    consumer.setFileMetadata(footer, requestedSchema, path);

    final Allocator allocator = bufferManager.getAllocator();
    final List<BlockMetaData> blocks = footer.getBlocks();
    List<BlockMetaData> selected = selectRowGroups(blocks, fileSchema);
    Map<BlockMetaData, Integer> rowGroupOf = new IdentityHashMap<>();
    for (int i = 0; i < blocks.size(); ++i) {
      rowGroupOf.put(blocks.get(i), i);
    }
    // STRIPES is the ORC term; for Parquet the analog is row groups. Reuse the same descriptor so
    // the summary layout stays common and we don't have to teach the reporter about a new field.
    counters.setDesc(QueryFragmentCounters.Desc.STRIPES, "0," + selected.size());
    counters.incrCounter(LlapIOCounters.SELECTED_ROWGROUPS, selected.size());

    try (LazyFile file = new LazyFile(path.getFileSystem(jobConf))) {
      Deque<RowGroupFetch> inFlight = new ArrayDeque<>();
      try {
        for (int i = 0; i < selected.size() && !isStopped.get(); ++i) {
          if (inFlight.isEmpty()) {
            inFlight.add(startAndObserve(file, allocator, projected,
                selected.get(i), rowGroupOf.get(selected.get(i))));
          }
          // The next row group's requests go out now so its transfer overlaps this one's decode.
          // Not once readsInline: that stream would do the transfer right here, before the decode.
          if (!readsInline && i + 1 < selected.size() && !isStopped.get() && projectedChunkBytes(
              inFlight.peek()) + projectedChunkBytes(projected, selected.get(i + 1)) <= lookaheadBudget) {
            inFlight.add(startAndObserve(file, allocator, projected, selected.get(i + 1),
                rowGroupOf.get(selected.get(i + 1))));
          }
          finishFetch(allocator, file, inFlight.poll());
        }
      } finally {
        for (RowGroupFetch fetch : inFlight) {
          abandon(allocator, fetch);
        }
      }
    }
  }

  /**
   * The row groups this split has to read: the ones whose first data page falls inside the split, as
   * Parquet's own input format assigns them, minus any the pushed-down predicate rules out on its
   * statistics or bloom filters. Returned in file order, since the fetch pipeline reads them in that order.
   */
  private List<BlockMetaData> selectRowGroups(List<BlockMetaData> blocks, MessageType fileSchema)
      throws IOException {
    long splitStart = split.getStart();
    long splitEnd = splitStart + split.getLength();
    List<BlockMetaData> selected = new ArrayList<>();
    for (BlockMetaData block : blocks) {
      long firstDataPage = block.getColumns().getFirst().getFirstDataPageOffset();
      if (firstDataPage >= splitStart && firstDataPage < splitEnd) {
        selected.add(block);
      }
    }
    FilterPredicate predicate = ParquetRecordReaderBase.toFilterPredicate(jobConf, fileSchema);
    if (predicate == null) {
      return selected;
    }
    FilterCompat.Filter filter = FilterCompat.get(predicate);
    // A miss opens the inode the filters are keyed on, as openFile does for the data.
    Path filtersPath = (fileKey == null) ? path : HdfsUtils.getFileIdPath(path, fileKey, daemonConf);
    return ParquetBloomFilters.filterRowGroups(filter, RowGroupFilter.filterRowGroups(filter, selected, fileSchema),
        footer.getFileMetaData(), filtersPath, jobConf, fileKey, cacheTag);
  }

  /** Whether the projection reaches into a group type, which this reader does not decode. */
  public boolean projectsNestedTypes() {
    for (Type field : requestedSchema.getFields()) {
      if (!field.isPrimitive()) {
        return true;
      }
    }
    return false;
  }

  /**
   * Leaf ordinals in {@code fileSchema.getColumns()}, which {@link #startFetch} uses to index
   * {@code BlockMetaData.getColumns()} - sound only because a row group lists its chunks in
   * file-schema leaf order, which parquet's own reader does not rely on.
   */
  static int[] findLeafIndexes(MessageType requestedSchema, MessageType fileSchema) {
    List<ColumnDescriptor> allLeaves = fileSchema.getColumns();
    List<Integer> selected = new ArrayList<>();
    for (Type field : requestedSchema.getFields()) {
      if (!fileSchema.containsField(field.getName())) {
        continue;
      }
      for (int i = 0; i < allLeaves.size(); ++i) {
        String[] path = allLeaves.get(i).getPath();
        // Single-segment path == top-level primitive; skip leaves buried inside a group.
        if (path.length == 1 && path[0].equals(field.getName())) {
          selected.add(i);
          break;
        }
      }
    }
    return selected.stream().mapToInt(Integer::intValue).toArray();
  }

  private static long projectedChunkBytes(int[] projected, BlockMetaData block) {
    long total = 0;
    for (int leaf : projected) {
      total += block.getColumns().get(leaf).getTotalSize();
    }
    return total;
  }

  private static long projectedChunkBytes(RowGroupFetch fetch) {
    long total = 0;
    for (ColumnChunkMetaData chunk : fetch.batch.chunks()) {
      total += chunk.getTotalSize();
    }
    return total;
  }

  /** One row group on its way in: buffers planned, missing ranges requested, not yet decoded. */
  private static final class RowGroupFetch {
    private final ParquetEncodedColumnBatch batch = new ParquetEncodedColumnBatch();
    private final List<ChunkPlan> columns = new ArrayList<>();
    private final List<Part> misses = new ArrayList<>();
    private final List<ReadRange> readRanges = new ArrayList<>();
  }

  /** The buffers covering one column chunk, in file order, and which stretches of them are new. */
  private record ChunkPlan(List<Part> parts, List<Gap> gaps) {
    ChunkPlan() {
      this(new ArrayList<>(), new ArrayList<>());
    }
  }

  /** One cache buffer's worth of a column chunk: a hit handed back by the cache, or a miss to fill. */
  private static final class Part {
    private MemoryBuffer buffer;
    private final DiskRange range;
    /** We hold one ref to release; until then a miss is a raw allocation to free. */
    private boolean owned;

    Part(MemoryBuffer buffer, DiskRange range, boolean owned) {
      this.buffer = buffer;
      this.range = range;
      this.owned = owned;
    }
  }

  /** {@code count} consecutive parts covering one contiguous missing sub-range; cached as a unit. */
  private record Gap(int firstPart, int count) {
  }

  /** One vectored range and the cache buffers it fills, in file order. */
  private record ReadRange(FileRange range, List<Part> parts) {
  }

  /** startFetch plus the inline-stream check, so lookahead fetches are examined too. */
  private RowGroupFetch startAndObserve(LazyFile file, Allocator allocator, int[] projected,
      BlockMetaData block, int rg) throws IOException {
    RowGroupFetch fetch = startFetch(file, allocator, projected, block, rg);
    // A fully cached row group issues no reads and says nothing about the stream; the first one
    // that does, lookahead or not, decides.
    if (!readsInline && !fetch.readRanges.isEmpty() && readAlreadyComplete(fetch)) {
      readsInline = true;
    }
    return fetch;
  }

  private RowGroupFetch startFetch(LazyFile file, Allocator allocator, int[] projected,
      BlockMetaData block, int rg) throws IOException {
    RowGroupFetch fetch = new RowGroupFetch();
    ColumnChunkMetaData[] chunks = new ColumnChunkMetaData[projected.length];
    for (int pc = 0; pc < projected.length; ++pc) {
      // Positional - see findLeafIndexes for the chunk-order assumption behind it.
      chunks[pc] = block.getColumns().get(projected[pc]);
    }
    fetch.batch.init(fileKey, rg, chunks);
    try {
      for (ColumnChunkMetaData chunk : chunks) {
        ChunkPlan column = new ChunkPlan();
        fetch.columns.add(column);
        planChunk(allocator, chunk.getStartingPos(),
            chunk.getStartingPos() + chunk.getTotalSize(), column, fetch.misses);
      }
      // The vectored dispatch is where non-async FS impls actually read; count it under HDFS_TIME.
      long hdfsStart = counters.startTimeCounter();
      requestMisses(file, fetch, layout.maxRangeBytes());
      counters.recordHdfsTime(hdfsStart);
    } catch (Throwable t) {
      // Throwable: a failed allocation throws an Error, and the buffers planned so far are the
      // only reference to cache memory that is already locked.
      abandon(allocator, fetch);
      throw t;
    }
    return fetch;
  }

  private void finishFetch(Allocator allocator, LazyFile file, RowGroupFetch fetch)
      throws IOException, InterruptedException {
    try {
      // Awaiting the vectored futures is where the miss bytes actually arrive from HDFS.
      long hdfsStart = counters.startTimeCounter();
      receiveMisses(file, fetch);
      counters.recordHdfsTime(hdfsStart);
      for (ChunkPlan column : fetch.columns) {
        cacheChunk(allocator, column);
      }
      for (int pc = 0; pc < fetch.columns.size(); ++pc) {
        setBatchColumn(fetch.batch, pc, fetch.columns.get(pc).parts);
      }
      // consumeData returns the batch on success; after a throw it is still ours.
      consumer.consumeData(fetch.batch);
    } catch (Throwable t) {
      // Throwable: decode and allocation both throw Errors, and this fetch's buffers are locked
      // cache memory that nothing else holds a reference to.
      abandon(allocator, fetch);
      throw t;
    }
  }

  /** Whether every vectored request this fetch issued had already finished when it returned. */
  private static boolean readAlreadyComplete(RowGroupFetch fetch) {
    for (ReadRange readRange : fetch.readRanges) {
      if (!readRange.range.getData().isDone()) {
        return false;
      }
    }
    return true;
  }

  /** Drops a fetch that will not be decoded: outstanding requests are cancelled, buffers released. */
  private void abandon(Allocator allocator, RowGroupFetch fetch) {
    for (ReadRange readRange : fetch.readRanges) {
      readRange.range.getData().cancel(true);
    }
    for (ChunkPlan column : fetch.columns) {
      for (Part part : column.parts) {
        if (part.owned) {
          bufferManager.decRefBuffer(part.buffer);
        } else {
          allocator.deallocate(part.buffer);
        }
      }
    }
  }

  /**
   * The split's file, opened on the first miss: a split the cache serves whole never opens it, which
   * on HDFS saves a NameNode round trip.
   */
  private final class LazyFile implements Closeable {
    private final FileSystem fs;
    private FSDataInputStream stream;
    private VectoredReadBuffers buffers;

    LazyFile(FileSystem fs) {
      this.fs = fs;
    }

    FSDataInputStream stream() throws IOException {
      if (stream == null) {
        stream = openFile(fs);
        buffers = VectoredReadBuffers.forStream(stream);
      }
      return stream;
    }

    /** The staging buffers for this stream's vectored reads; opens the stream to pick them. */
    VectoredReadBuffers buffers() throws IOException {
      stream();
      return buffers;
    }

    @Override
    public void close() throws IOException {
      if (stream != null) {
        stream.close();
      }
    }
  }

  /**
   * Opens the file through its inode path when it has one, so a rename or a re-create since the
   * footer read cannot hand back another file's bytes. {@code fs} is still the real path's, since
   * the inode path has no scheme. Package-private so a test can observe the read pattern.
   */
  FSDataInputStream openFile(FileSystem fs) throws IOException {
    return fs.open(HdfsUtils.getFileIdPath(path, fileKey, daemonConf));
  }

  /** Lets the allocator abandon a wait for memory once the fragment is cancelled. */
  private void allocateMultiple(Allocator allocator, MemoryBuffer[] dest, int size) {
    if (allocator instanceof StoppableAllocator stoppable) {
      stoppable.allocateMultiple(dest, size, DATA_BUFFER_FACTORY, isStopped);
    } else {
      allocator.allocateMultiple(dest, size, DATA_BUFFER_FACTORY);
    }
  }

  /**
   * Works out which buffers cover column chunk {@code [start, end)} without touching the file: cache
   * hits as returned by getFileData, and freshly allocated power-of-two buffers for everything
   * missing. Misses are appended to {@code allMisses} so the whole row group can be read at once.
   */
  private void planChunk(Allocator allocator, long start, long end,
      ChunkPlan column, List<Part> allMisses) throws IOException {
    DiskRangeList head = new DiskRangeList(start, end);
    if (fileKey != null) {
      head = lowLevelCache.getFileData(fileKey, head, 0, ParquetCacheLayout.CACHE_CHUNK_FACTORY,
          counters, new BooleanRef());
    }
    DiskRangeList current = head;
    try {
      for (; current != null; current = current.next) {
        if (current.hasData()) {
          column.parts.add(new Part(((CacheChunk) current).getBuffer(), current, true));
        } else {
          planGap(allocator, current, column, allMisses);
        }
      }
    } catch (Throwable t) {
      // Throwable: a failed allocation in planGap throws an Error, and the hits past the failure
      // point are still locked by getFileData; the caller only knows about the parts already
      // recorded.
      for (current = current.next; current != null; current = current.next) {
        if (current.hasData()) {
          bufferManager.decRefBuffer(((CacheChunk) current).getBuffer());
        }
      }
      throw t;
    }
  }

  /**
   * Records one gap in the cache's coverage of the chunk as consecutive freshly allocated
   * power-of-two buffers, and appends each part to {@code allMisses} so the caller can request them
   * all in one vectored call.
   */
  private void planGap(Allocator allocator, DiskRangeList missing, ChunkPlan column,
      List<Part> allMisses) throws IOException {
    LlapHiveUtils.throwIfCacheOnlyRead(cacheOnly);
    int[] sizes = layout.bufferSizes(missing.getEnd() - missing.getOffset());
    column.gaps.add(new Gap(column.parts.size(), sizes.length));
    long partFrom = missing.getOffset();
    for (int size : sizes) {
      MemoryBuffer[] one = new MemoryBuffer[1];
      allocateMultiple(allocator, one, size);
      // The cache accounts and serves the bytes up to the buffer's limit.
      ByteBuffer raw = one[0].getByteBufferRaw();
      raw.limit(raw.position() + size);
      Part part = new Part(one[0], new DiskRange(partFrom, partFrom + size), false);
      column.parts.add(part);
      allMisses.add(part);
      partFrom += size;
    }
  }

  /**
   * Requests every missing buffer of a row group in one vectored call, one range per run of
   * adjacent buffers. Column chunks sit back to back in the file, so a projection that keeps
   * neighbouring columns reads them together; runs are capped so the row group arrives as
   * several concurrent requests rather than one. A filesystem without a vectored implementation
   * reads the ranges in turn.
   */
  private static void requestMisses(LazyFile file, RowGroupFetch fetch, int maxRange)
      throws IOException {
    List<Part> misses = fetch.misses;
    if (misses.isEmpty()) {
      return;
    }
    misses.sort(Comparator.comparingLong(part -> part.range.getOffset()));
    List<ReadRange> readRanges = new ArrayList<>();
    int i = 0;
    while (i < misses.size()) {
      long from = misses.get(i).range.getOffset();
      long to = misses.get(i).range.getEnd();
      int j = i + 1;
      while (j < misses.size()) {
        DiskRange next = misses.get(j).range;
        if (next.getOffset() != to || next.getEnd() - from > maxRange) {
          break;
        }
        to = next.getEnd();
        ++j;
      }
      readRanges.add(
          new ReadRange(FileRange.createFileRange(from, (int) (to - from)), misses.subList(i, j)));
      i = j;
    }
    List<FileRange> ranges =
        readRanges.stream().map(ReadRange::range).collect(Collectors.toList());
    VectoredReadBuffers buffers = file.buffers();
    file.stream().readVectored(ranges, buffers::allocate, buffers::release);
    // Only requests the stream accepted are the fetch's to wait for or cancel.
    fetch.readRanges.addAll(readRanges);
  }

  /** Waits for the requested ranges and copies each into the cache buffers it covers. */
  private static void receiveMisses(LazyFile file, RowGroupFetch fetch) throws IOException {
    for (ReadRange readRange : fetch.readRanges) {
      ByteBuffer data = FutureIO.awaitFuture(readRange.range.getData());
      for (Part part : readRange.parts) {
        int length = part.range.getLength();
        ByteBuffer src = data.duplicate();
        src.position(data.position() + (int) (part.range.getOffset() - readRange.range.getOffset()));
        src.limit(src.position() + length);
        part.buffer.getByteBufferRaw().duplicate().put(src);
      }
      file.buffers().release(data);
    }
  }

  /** Hands one column's freshly read buffers to the cache; every part then carries a ref we own. */
  private void cacheChunk(Allocator allocator, ChunkPlan column) {
    for (Gap gap : column.gaps) {
      List<Part> parts = column.parts.subList(gap.firstPart, gap.firstPart + gap.count);
      if (fileKey == null) {
        for (Part part : parts) {
          bufferManager.incRefBuffer(part.buffer);
          part.owned = true;
        }
        // No cache key => no putFileData; each part is already on the ref-counted side
        // (incRefBuffer + owned=true), so cleanup will decRef rather than deallocate. Skip the
        // cache-put loop.
        continue;
      }
      // One range at a time so a mid-run throw from putFileData (e.g. the length-mismatch guard
      // in LowLevelCacheImpl) leaves ownership clean: parts already handled are marked owned so
      // cleanup calls decRefBuffer on cache-owned memory, while the current and later ones stay
      // raw allocations that cleanup can safely deallocate.
      for (Part part : parts) {
        MemoryBuffer fresh = part.buffer;
        MemoryBuffer[] pair = {fresh};
        DiskRange[] range = {part.range};
        lowLevelCache.putFileData(fileKey, range, pair, 0, Priority.NORMAL, counters, cacheTag);
        if (pair[0] != fresh) {
          // The cache kept its own buffer (locked for us) and unlocked ours without freeing it.
          allocator.deallocate(fresh);
          part.buffer = pair[0];
        }
        part.owned = true;
      }
    }
  }

  private static void setBatchColumn(ParquetEncodedColumnBatch batch, int pc, List<Part> parts) {
    int n = parts.size();
    MemoryBuffer[] columnBuffers = new MemoryBuffer[n];
    long[] bufferOffsets = new long[n];
    int[] bufferLengths = new int[n];
    batch.columnBuffers()[pc] = columnBuffers;
    batch.bufferOffsets()[pc] = bufferOffsets;
    batch.bufferLengths()[pc] = bufferLengths;
    for (int i = 0; i < n; ++i) {
      Part part = parts.get(i);
      columnBuffers[i] = part.buffer;
      bufferOffsets[i] = part.range.getOffset();
      bufferLengths[i] = part.range.getLength();
    }
  }

  @Override
  public void returnData(ParquetEncodedColumnBatch batch) {
    for (MemoryBuffer[] column : batch.columnBuffers()) {
      for (MemoryBuffer buffer : column) {
        bufferManager.decRefBuffer(buffer);
      }
    }
  }

  @Override
  public void pause() {
    // The reader has no pausable state: the IO thread runs one row group at a time and yields on
    // finishFetch() naturally. Kept to satisfy the ConsumerFeedback contract.
  }

  @Override
  public void unpause() {
    // See pause(): no state to resume.
  }

  @Override
  public void stop() {
    isStopped.set(true);
  }

  @Override
  public TezCounters getTezCounters() {
    return counters.getTezCounters();
  }
}
