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

package org.apache.hadoop.hive.ql.io.parquet.vector;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.io.CacheTag;
import org.apache.hadoop.hive.common.io.DataCache;
import org.apache.hadoop.hive.common.io.FileMetadataCache;
import org.apache.hadoop.hive.common.io.encoded.MemoryBufferOrBuffers;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.llap.LlapCacheAwareFs;
import org.apache.hadoop.hive.llap.LlapHiveUtils;
import org.apache.hadoop.hive.llap.ParquetCacheLayout;
import org.apache.hadoop.hive.llap.io.api.LlapProxy;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedBatchUtil;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatchCtx;
import org.apache.hadoop.hive.ql.io.BucketIdentifier;
import org.apache.hadoop.hive.ql.io.HdfsUtils;
import org.apache.hadoop.hive.ql.io.IOConstants;
import org.apache.hadoop.hive.ql.io.RowPositionAwareVectorizedRecordReader;
import org.apache.hadoop.hive.ql.io.SyntheticFileId;
import org.apache.hadoop.hive.ql.io.parquet.ParquetRecordReaderBase;
import org.apache.hadoop.hive.ql.io.parquet.read.DataWritableReadSupport;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.hive.ql.plan.PartitionDesc;
import org.apache.hadoop.hive.serde2.ColumnProjectionUtils;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.InputSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.compat.RowGroupFilter;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.format.converter.ParquetMetadataConverter.MetadataFilter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.apache.parquet.hadoop.ParquetInputSplit;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopStreams;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.MessageType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.ZoneId;
import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.Set;
import java.util.TreeMap;

import static org.apache.hadoop.hive.ql.metadata.RowLineageUtils.getRequestedSchemaWithRowLineageColumns;
import static org.apache.parquet.format.converter.ParquetMetadataConverter.NO_FILTER;

/**
 * This reader is used to read a batch of record from inputsplit, part of the code is referred
 * from Apache Spark and Apache Parquet.
 */
public class VectorizedParquetRecordReader extends ParquetRecordReaderBase
  implements RecordReader<NullWritable, VectorizedRowBatch>, RowPositionAwareVectorizedRecordReader {
  public static final Logger LOG = LoggerFactory.getLogger(VectorizedParquetRecordReader.class);
  private final Map<String, Object> initialDefaults;

  private List<Integer> colsToInclude;

  protected MessageType fileSchema;
  protected MessageType requestedSchema;
  private List<String> columnNamesList;
  private List<TypeInfo> columnTypesList;
  private VectorizedRowBatchCtx rbCtx;
  private Object[] partitionValues;
  private boolean addPartitionCols = true;
  private Path cacheFsPath;
  private ParquetRowGroupDecoder rowGroupDecoder;

  /**
   * For each request column, the reader to read this column. This is NULL if this column
   * is missing from the file, in which case we populate the attribute with NULL.
   */
  private VectorizedColumnReader[] columnReaders;

  /**
   * The number of rows that have been returned.
   */
  private long rowsReturned = 0;

  /**
   * The number of rows that have been reading, including the current in flight row group.
   */
  private long totalCountLoadedSoFar = 0;

  /**
   * The total number of rows this RecordReader will eventually read. The sum of the
   * rows of all the row groups.
   */
  protected long totalRowCount = 0;
  private ZoneId writerTimezone;
  private final BucketIdentifier bucketIdentifier;

  // number of rows returned with the last batch
  private int lastReturnedRowCount = -1;

  // row number (in the file) of the first row returned in the last batch
  private long currentRowNumInRowGroup = -1;

  // index of the current rowgroup, incremented after reader.readNextRowGroup() calls
  private int currentRowGroupIndex = -1;

  private Map<Integer, Long> rowGroupNumToRowPos = new HashMap<>();

  // LLAP cache integration
  // TODO: also support fileKey in splits, like OrcSplit does
  private Object cacheKey = null;
  private CacheTag cacheTag = null;

  public VectorizedParquetRecordReader(InputSplit oldInputSplit, JobConf conf) throws IOException {
    this(oldInputSplit, conf, null, null, null);
  }

  public VectorizedParquetRecordReader(InputSplit oldInputSplit, JobConf conf, FileMetadataCache metadataCache,
      DataCache dataCache, Configuration cacheConf, ParquetMetadata parquetMetadata,
      Map<String, Object> initialDefaults) throws IOException {
    super(conf, oldInputSplit);
    try {
      this.metadataCache = metadataCache;
      this.cache = dataCache;
      this.cacheConf = cacheConf;
      this.initialDefaults = initialDefaults;

      if (metadataCache != null) {
        cacheKey = SyntheticFileId.fromJobConf(conf);
        if (cacheKey == null) {
          cacheKey = LlapHiveUtils.createFileIdUsingFS(filePath.getFileSystem(conf), filePath, cacheConf);
        }
        // createFileIdUsingFS() might yield to null in certain configurations
        if (cacheKey != null) {
          cacheTag = cacheTagOfParquetFile(filePath, cacheConf, conf);
          // If we are going to use cache, change the path to depend on file ID for extra consistency.
          filePath = HdfsUtils.getFileIdPath(filePath, cacheKey, cacheConf);
        }
      }

      setupMetadataAndParquetSplit(conf, parquetMetadata);

      colsToInclude = ColumnProjectionUtils.getReadColumnIDs(conf);
      //initialize the rowbatchContext
      rbCtx = Utilities.getVectorizedRowBatchCtx(jobConf);

      if (parquetInputSplit != null) {
        initialize(parquetInputSplit, conf);
      }
      initPartitionValues(fileSplit, conf);
      bucketIdentifier = BucketIdentifier.from(conf, filePath);
    } catch (Throwable e) {
      LOG.error("Failed to create the vectorized reader due to exception " + e);
      throw new RuntimeException(e);
    }
  }

  public VectorizedParquetRecordReader(InputSplit oldInputSplit, JobConf conf, FileMetadataCache metadataCache,
      DataCache dataCache, Configuration cacheConf) throws IOException {
    this(oldInputSplit, conf, metadataCache, dataCache, cacheConf, null, null);
  }

  private void initPartitionValues(FileSplit fileSplit, JobConf conf) throws IOException {
     int partitionColumnCount = rbCtx.getPartitionColumnCount();
     if (partitionColumnCount > 0) {
       partitionValues = new Object[partitionColumnCount];
       VectorizedRowBatchCtx.getPartitionValues(rbCtx, conf, fileSplit, partitionValues);
     } else {
       partitionValues = null;
     }
  }

  @Override
  protected ParquetMetadata getParquetMetadata(Path path, JobConf conf) throws IOException {
    return readSplitFooter(conf, filePath, cacheKey, NO_FILTER, cacheTag);
  }

  @SuppressWarnings("deprecation")
  public void initialize(
      ParquetInputSplit split,
    JobConf configuration) throws IOException, InterruptedException, HiveException {

    List<BlockMetaData> blocks;

    boolean indexAccess =
      configuration.getBoolean(DataWritableReadSupport.PARQUET_COLUMN_INDEX_ACCESS, false);
    long[] rowGroupOffsets = split.getRowGroupOffsets();

    String columnNames = configuration.get(IOConstants.COLUMNS);
    columnNamesList = DataWritableReadSupport.getColumnNames(columnNames);
    String columnTypes = configuration.get(IOConstants.COLUMNS_TYPES);
    columnTypesList = DataWritableReadSupport.getColumnTypes(columnTypes);

    Set<Long> offsets = new HashSet<>();
    for (long offset : rowGroupOffsets) {
      offsets.add(offset);
    }
    blocks = new ArrayList<>();
    long allRowsInFile = 0;
    int blockIndex = 0;
    for (BlockMetaData block : parquetMetadata.getBlocks()) {
      if (offsets.contains(block.getStartingPos())) {
        rowGroupNumToRowPos.put(blockIndex++, allRowsInFile);
        blocks.add(block);
      }
      allRowsInFile += block.getRowCount();
    }
    // verify we found them all
    if (blocks.size() != rowGroupOffsets.length) {
      long[] foundRowGroupOffsets = new long[parquetMetadata.getBlocks().size()];
      for (int i = 0; i < foundRowGroupOffsets.length; i++) {
        foundRowGroupOffsets[i] = parquetMetadata.getBlocks().get(i).getStartingPos();
      }
      // this should never happen.
      // provide a good error message in case there's a bug
      throw new IllegalStateException(
        "All the offsets listed in the split should be found in the file."
          + " expected: " + Arrays.toString(rowGroupOffsets)
          + " found: " + blocks
          + " out of: " + Arrays.toString(foundRowGroupOffsets)
          + " in range " + split.getStart() + ", " + split.getEnd());
    }

    for (BlockMetaData block : blocks) {
      this.totalRowCount += block.getRowCount();
    }
    this.fileSchema = parquetMetadata.getFileMetaData().getSchema();
    // Per-file state only, so it is built here and reused for every row group of the split.
    this.rowGroupDecoder = new ParquetRowGroupDecoder(fileSchema, initialDefaults);
    this.writerTimezone = DataWritableReadSupport
        .getWriterTimeZoneId(parquetMetadata.getFileMetaData().getKeyValueMetaData());

    colsToInclude = ColumnProjectionUtils.getReadColumnIDs(configuration);
    requestedSchema = DataWritableReadSupport
      .getRequestedSchema(indexAccess, columnNamesList, columnTypesList, fileSchema, configuration);
    requestedSchema = getRequestedSchemaWithRowLineageColumns(rbCtx, requestedSchema, fileSchema, colsToInclude);

    Path path = wrapPathForCache(filePath, cacheKey, configuration, blocks, cacheTag);
    this.reader = new ParquetFileReader(
      configuration, parquetMetadata.getFileMetaData(), path, blocks, requestedSchema.getColumns());
  }

  /**
   * Prunes the row groups of this split with the pushed down predicate.
   *
   * <p>Statistics come from the footer, which is already in memory. Bloom filters live in the data file and
   * need an open reader.
   */
  @Override
  protected List<BlockMetaData> filterRowGroups(FilterCompat.Filter filter, List<BlockMetaData> splitGroup,
      FileMetaData fileMetaData) throws IOException {
    List<BlockMetaData> statsFiltered = super.filterRowGroups(filter, splitGroup, fileMetaData);
    if (statsFiltered.isEmpty() || !jobConf.getBoolean(ParquetInputFormat.BLOOM_FILTERING_ENABLED, true)) {
      return statsFiltered;
    }
    BloomFilterPlan plan = bloomFilterPlan(filter);
    if (!plan.canPrune()) {
      return statsFiltered;
    }
    SortedMap<Long, Integer> ranges = bloomFilterRanges(plan.columnsRead(), statsFiltered);
    if (ranges != null && ranges.isEmpty()) {
      return statsFiltered;
    }
    if (ranges == null && isCacheOnlyRead()) {
      // the filters cannot be served from the cache, and the file may not be read to get them
      return statsFiltered;
    }

    Map<Long, MemoryBufferOrBuffers> cached = null;
    try {
      cached = (ranges == null) ? null : cachedBloomFilters(ranges);
      try (ParquetFileReader bloomFilterReader = openBloomFilterReader(fileMetaData, statsFiltered, ranges,
          cached)) {
        return RowGroupFilter.filterRowGroups(
            Collections.singletonList(RowGroupFilter.FilterLevel.BLOOMFILTER), filter, statsFiltered,
            bloomFilterReader);
      }
    } catch (Exception e) {
      if (isCacheOnlyRead()) {
        // a miss is the answer the caller asked for, as it is of every other read this mode makes
        throw e;
      }
      // the row groups these would have dropped are read instead, which costs time and not correctness
      LOG.warn("Skipping the bloom filters of " + filePath + ", reading the row groups statistics kept", e);
      return statsFiltered;
    } finally {
      if (cached != null) {
        cached.values().forEach(metadataCache::decRefBuffer);
      }
    }
  }

  /**
   * A reader over the bloom filters this predicate needs, served from the LLAP metadata cache where there
   * is one and read from the file where there is not.
   */
  private ParquetFileReader openBloomFilterReader(FileMetaData fileMetaData, List<BlockMetaData> blocks,
      SortedMap<Long, Integer> ranges, Map<Long, MemoryBufferOrBuffers> cached) throws IOException {
    ParquetMetadata metadata = new ParquetMetadata(fileMetaData, blocks);
    // Without a record filter: parquet filters row groups in the constructor otherwise, reading every
    // bloom filter a second time and seeking to chunks that are not among the cached ranges.
    ParquetReadOptions options = HadoopReadOptions.builder(jobConf, filePath)
        .withRecordFilter(FilterCompat.NOOP).build();
    if (cached == null) {
      return new ParquetFileReader(jobConf, filePath, metadata, options);
    }
    List<ParquetFilterDataFromCache.Range> cachedRanges = new ArrayList<>(ranges.size());
    for (Map.Entry<Long, Integer> range : ranges.entrySet()) {
      cachedRanges.add(new ParquetFilterDataFromCache.Range(range.getKey(), range.getValue(),
          cached.get(range.getKey())));
    }
    ParquetFilterDataFromCache input = new ParquetFilterDataFromCache(cachedRanges, filePath, jobConf);
    return ParquetFileReader.open(input, metadata, options, input);
  }

  private Map<Long, MemoryBufferOrBuffers> cachedBloomFilters(SortedMap<Long, Integer> ranges)
      throws IOException {
    if (cacheKey == null || metadataCache == null) {
      return null;
    }
    return LlapProxy.getIo().parquet().getBloomFilterBuffersFromCache(filePath, jobConf, cacheTag, cacheKey,
        ranges);
  }

  /**
   * The bloom filters of these row groups that the predicate could prune on, as offset to length. Empty
   * when none of the usable columns carries one, so the level can be skipped. Null when one records no
   * length, as files written before Parquet stored it do: those are read from the file rather than cached.
   */
  @VisibleForTesting
  static SortedMap<Long, Integer> bloomFilterRanges(Set<ColumnPath> columns, List<BlockMetaData> blocks) {
    SortedMap<Long, Integer> ranges = new TreeMap<>();
    for (BlockMetaData block : blocks) {
      for (ColumnChunkMetaData column : block.getColumns()) {
        // The path is tested first because reading the offset of an encrypted chunk decrypts its metadata,
        // which throws when the query holds no key for that column.
        if (!columns.contains(column.getPath())) {
          continue;
        }
        long offset = column.getBloomFilterOffset();
        if (offset <= 0) {
          continue;
        }
        int length = column.getBloomFilterLength();
        if (length <= 0) {
          return null;
        }
        ranges.put(offset, length);
      }
    }
    return ranges;
  }

  /**
   * What the bloom filter level can do with a predicate: the columns Parquet may read a filter for, and
   * whether dropping a row group is possible at all. The two differ, and conflating them leaves a read
   * unserved: an OR only drops a row group when both of its sides do, but BloomFilterImpl still reads the
   * filter of a side that can prune, so its column has to be fetched even when the OR itself cannot prune.
   */
  record BloomFilterPlan(Set<ColumnPath> columnsRead, boolean canPrune) {
    private static final BloomFilterPlan NONE = new BloomFilterPlan(Set.of(), false);
  }

  static BloomFilterPlan bloomFilterPlan(FilterCompat.Filter filter) {
    if (!(filter instanceof FilterCompat.FilterPredicateCompat predicateFilter)) {
      return BloomFilterPlan.NONE;
    }
    Set<ColumnPath> columnsRead = new HashSet<>();
    boolean canPrune = prunesWithBloomFilter(predicateFilter.getFilterPredicate(), columnsRead);
    return new BloomFilterPlan(columnsRead, canPrune);
  }

  /**
   * Answers whether this predicate can drop a row group, adding the columns Parquet reads a filter for.
   * A bloom filter only proves a value absent, so it serves equality and set membership and nothing else.
   */
  private static boolean prunesWithBloomFilter(FilterPredicate predicate, Set<ColumnPath> columnsRead) {
    switch (predicate) {
      // eq(col, null) asks for nulls, which a bloom filter says nothing about
      case Operators.Eq<?> eq -> {
        if (eq.getValue() == null) {
          return false;
        }
        columnsRead.add(eq.getColumn().getColumnPath());
        return true;
      }
      case Operators.In<?> in -> {
        columnsRead.add(in.getColumn().getColumnPath());
        return true;
      }
      // both sides are walked whatever they answer, since a side that can prune has its filter read
      // even where the node above it cannot
      case Operators.And and -> {
        boolean left = prunesWithBloomFilter(and.getLeft(), columnsRead);
        boolean right = prunesWithBloomFilter(and.getRight(), columnsRead);
        return left || right;
      }
      case Operators.Or or -> {
        boolean left = prunesWithBloomFilter(or.getLeft(), columnsRead);
        boolean right = prunesWithBloomFilter(or.getRight(), columnsRead);
        return left && right;
      }
      default -> {
        return false;
      }
    }
  }

  private boolean isCacheOnlyRead() {
    return cacheKey != null && metadataCache != null
        && HiveConf.getBoolVar(jobConf, HiveConf.ConfVars.LLAP_IO_CACHE_ONLY);
  }

  private Path wrapPathForCache(Path path, Object fileKey, JobConf configuration,
      List<BlockMetaData> blocks, CacheTag tag) throws IOException {
    if (fileKey == null || cache == null) {
      return path;
    }
    HashSet<ColumnPath> includedCols = new HashSet<>();
    for (ColumnDescriptor col : requestedSchema.getColumns()) {
      includedCols.add(ColumnPath.get(col.getPath()));
    }
    // We could make some assumptions given how the reader currently does the work (consecutive
    // chunks, etc.; blocks and columns stored in offset order in the lists), but we won't -
    // just save all the chunk boundaries and lengths for now.
    TreeMap<Long, Long> chunkIndex = new TreeMap<>();
    for (BlockMetaData block : blocks) {
      for (ColumnChunkMetaData mc : block.getColumns()) {
        if (!includedCols.contains(mc.getPath())) continue;
        chunkIndex.put(mc.getStartingPos(), mc.getStartingPos() + mc.getTotalSize());
      }
    }
    // Register the cache-aware path so that Parquet reader would go thru it.
    configuration.set("fs." + LlapCacheAwareFs.SCHEME + ".impl",
        LlapCacheAwareFs.class.getCanonicalName());
    path = LlapCacheAwareFs.registerFile(cache, path, fileKey, chunkIndex, configuration, tag,
        new ParquetCacheLayout(cache.getAllocator(), cacheConf));
    this.cacheFsPath = path;
    return path;
  }

  private ParquetMetadata readSplitFooter(JobConf configuration, final Path file,
      Object cacheKey, MetadataFilter filter, CacheTag tag) throws IOException {
    if (cacheKey == null || metadataCache == null) {
      // Non-LLAP case
      FileSystem fs = file.getFileSystem(configuration);
      FileStatus stat = fs.getFileStatus(file);
      return readFooterFromFile(file, fs, stat, filter);
    } else {
      // Fallback path outside the native encoded reader: no per-fragment counters here, so the
      // footer lookup doesn't contribute to META_HIT / META_MISS in the LLAP IO summary.
      MemoryBufferOrBuffers footerData = LlapProxy.getIo().parquet()
          .getFooterBuffersFromCache(file, configuration, tag, cacheKey, null);
      return ParquetFileReader.readFooter(new ParquetFooterInputFromCache(footerData), filter);
    }
  }

  private ParquetMetadata readFooterFromFile(final Path file, final FileSystem fs,
      final FileStatus stat, MetadataFilter filter) throws IOException {
    InputFile inputFile = new InputFile() {
      @Override
      public SeekableInputStream newStream() throws IOException {
        return HadoopStreams.wrap(fs.open(file));
      }
      @Override
      public long getLength() {
        return stat.getLen();
      }
    };
    return ParquetFileReader.readFooter(inputFile, filter);
  }

  public static CacheTag cacheTagOfParquetFile(Path path, Configuration cacheConf, JobConf jobConf) {
    return cacheTagOfParquetFile(path, cacheConf, LlapHiveUtils.findMapWork(jobConf));
  }

  public static CacheTag cacheTagOfParquetFile(Path path, Configuration cacheConf, MapWork mapWork) {
    if (!HiveConf.getBoolVar(cacheConf, ConfVars.LLAP_TRACK_CACHE_USAGE) || mapWork == null) {
      return null;
    }
    PartitionDesc partitionDesc = LlapHiveUtils.partitionDescForPath(path, mapWork.getPathToPartitionInfo());
    return LlapHiveUtils.getCacheTag(path, true, partitionDesc);
  }


  private FileMetadataCache metadataCache;
  private DataCache cache;
  private Configuration cacheConf;

  @Override
  public boolean next(
    NullWritable nullWritable,
    VectorizedRowBatch vectorizedRowBatch) throws IOException {
    boolean hasMore = nextBatch(vectorizedRowBatch);
    if (bucketIdentifier != null) {
      rbCtx.setBucketAndWriteIdOf(vectorizedRowBatch, bucketIdentifier);
    }
    return hasMore;
  }

  @Override
  public NullWritable createKey() {
    return NullWritable.get();
  }

  @Override
  public VectorizedRowBatch createValue() {
    return rbCtx.createVectorizedRowBatch();
  }

  @Override
  public long getPos() throws IOException {
    //TODO
    return 0;
  }

  @Override
  public void close() throws IOException {
    if (cacheFsPath != null) {
      LlapCacheAwareFs.unregisterFile(cacheFsPath);
    }
    if (reader != null) {
      reader.close();
    }
  }

  @Override
  public float getProgress() throws IOException {
    //TODO
    return 0;
  }

  @Override
  public long getRowNumber() throws IOException {
    return rowGroupNumToRowPos.get(currentRowGroupIndex) + currentRowNumInRowGroup;
  }

  /**
   * Advances to the next batch of rows. Returns false if there are no more.
   */
  private boolean nextBatch(VectorizedRowBatch columnarBatch) throws IOException {
    currentRowNumInRowGroup += lastReturnedRowCount;

    VectorizedBatchUtil.resetNonPartitionColumns(columnarBatch);
    if (rowsReturned >= totalRowCount) {
      return false;
    }

    // Add partition cols if necessary (see VectorizedOrcInputFormat for details).
    if (addPartitionCols) {
      if (partitionValues != null) {
        rbCtx.addPartitionColsToBatch(columnarBatch, partitionValues);
      }
      addPartitionCols = false;
    }
    checkEndOfRowGroup();

    int num = (int) Math.min(VectorizedRowBatch.DEFAULT_SIZE, totalCountLoadedSoFar - rowsReturned);
    if (colsToInclude.size() > 0) {
      for (int i = 0; i < columnReaders.length; ++i) {
        if (columnReaders[i] == null) {
          continue;
        }
        columnarBatch.cols[colsToInclude.get(i)].isRepeating = true;
        columnReaders[i].readBatch(num, columnarBatch.cols[colsToInclude.get(i)],
            columnTypesList.get(colsToInclude.get(i)));
      }
    }
    lastReturnedRowCount = num;
    rowsReturned += num;
    columnarBatch.size = num;
    return true;
  }

  private void checkEndOfRowGroup() throws IOException {
    if (rowsReturned != totalCountLoadedSoFar) {
      return;
    }
    PageReadStore pages = reader.readNextRowGroup();
    if (pages == null) {
      throw new IOException("expecting more rows but reached last block. Read "
        + rowsReturned + " out of " + totalRowCount);
    }
    // Delegate the (Hive-type-driven) column-reader construction to the shared helper so the
    // LLAP cache-backed consumer can reuse the exact same logic. Behavior is unchanged.
    columnReaders = rowGroupDecoder.buildColumnReaders(
        pages, requestedSchema, columnTypesList, colsToInclude,
        ColumnProjectionUtils.isReadAllColumns(jobConf),
        new ParquetRowGroupDecoder.TimestampConversionOptions(skipTimestampConversion, writerTimezone,
            skipProlepticConversion, legacyConversionEnabled));

    currentRowNumInRowGroup = 0;
    currentRowGroupIndex++;

    totalCountLoadedSoFar += pages.getRowCount();
  }
}
