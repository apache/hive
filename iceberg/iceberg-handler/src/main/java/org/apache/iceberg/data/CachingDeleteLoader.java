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

package org.apache.iceberg.data;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.io.CacheTag;
import org.apache.hadoop.hive.common.io.FileMetadataCache;
import org.apache.hadoop.hive.common.io.encoded.MemoryBuffer;
import org.apache.hadoop.hive.common.io.encoded.MemoryBufferOrBuffers;
import org.apache.hadoop.hive.conf.DeleteCacheLevel;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.llap.LlapHiveUtils;
import org.apache.hadoop.hive.ql.exec.ObjectCache;
import org.apache.hadoop.hive.ql.exec.ObjectCacheFactory;
import org.apache.hadoop.hive.ql.io.parquet.vector.VectorizedParquetRecordReader;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.DeletionVectors;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.deletes.PositionDeleteIndexUtil;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.IOUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mr.hive.DeleteCacheCounters;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.CharSequenceMap;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.SerializationUtil;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CachingDeleteLoader extends BaseDeleteLoader {
  private static final Logger LOG = LoggerFactory.getLogger(CachingDeleteLoader.class);
  // A put that finds the cache full evicts while that frees memory, then fails instead of waiting for memory.
  private static final AtomicBoolean DO_NOT_WAIT = new AtomicBoolean(true);
  // A delete file decoded once per query, the serialized deletes of each data file it references, is kept in the
  // query's cache under its location plus this suffix
  private static final String DECODED_KEY_SUFFIX = "#decoded";

  private final ObjectCache queryCache;
  private final Function<DeleteFile, InputFile> loadInputFile;
  // null without the LLAP metadata cache, or at cache level none
  private final LlapDeleteCache llapCache;
  private final boolean cachePositionDeleteFiles;
  private final Map<String, Set<String>> referencedDataFiles;

  /**
   * A loader without the LLAP metadata cache: decoded deletes are shared only through the query's object cache.
   */
  public CachingDeleteLoader(Function<DeleteFile, InputFile> loadInputFile, Configuration conf) {
    this(loadInputFile, conf, null);
  }

  /**
   * A loader that also reads deletes through the LLAP metadata cache, unless the cache level is none. The context is
   * the task whose counters the metadata cache lookups and puts are counted in. The cacheConf is the LLAP daemon's
   * configuration, injected with the metadata cache.
   */
  public CachingDeleteLoader(Function<DeleteFile, InputFile> loadInputFile, TaskAttemptContext context,
      FileMetadataCache metadataCache, Configuration cacheConf) {
    this(loadInputFile, context.getConfiguration(),
        metadataCache == null || DeleteCacheLevel.of(context.getConfiguration()) == DeleteCacheLevel.NONE ? null :
            new LlapDeleteCache(context, metadataCache, cacheConf));
  }

  private CachingDeleteLoader(Function<DeleteFile, InputFile> loadInputFile, Configuration conf,
      LlapDeleteCache llapCache) {
    super(loadInputFile);

    String queryId = HiveConf.getVar(conf, HiveConf.ConfVars.HIVE_QUERY_ID);
    this.queryCache = ObjectCacheFactory.getCache(conf, queryId, false);
    this.loadInputFile = loadInputFile;
    this.llapCache = llapCache;
    this.cachePositionDeleteFiles = DeleteCacheLevel.of(conf) == DeleteCacheLevel.ALL;
    this.referencedDataFiles =
        llapCache != null && cachePositionDeleteFiles ? referencedDataFilesByDeleteFile() : null;
  }

  @Override
  protected boolean canCache(long size) {
    return queryCache != null;
  }

  @Override
  protected <V> V getOrLoad(String key, Supplier<V> valueSupplier, long valueSize) {
    try {
      return queryCache.retrieve(key, valueSupplier::get);
    } catch (HiveException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Loads the deletes of a data file through the LLAP metadata cache, when one is injected. Deletes are cached as
   * deletion vectors in their serialized form, deserialized on every hit. A DV is keyed by its Puffin file and offset,
   * the blob the spec identifies it by. Position delete files are cached in the same form, split per data file and
   * keyed by the delete file and the data file; a partition-scoped delete file also has an entry listing the data
   * files it references. Delete files are immutable.
   */
  @Override
  public PositionDeleteIndex loadPositionDeletes(Iterable<DeleteFile> deleteFiles, CharSequence filePath) {
    if (llapCache == null) {
      return super.loadPositionDeletes(deleteFiles, filePath);
    }
    if (ContentFileUtil.containsSingleDV(deleteFiles)) {
      return getOrReadDV(Iterables.getOnlyElement(deleteFiles), filePath);
    }
    if (cachePositionDeleteFiles) {
      return getOrReadPositionDeletes(deleteFiles, filePath);
    }
    return super.loadPositionDeletes(deleteFiles, filePath);
  }

  private PositionDeleteIndex getOrReadDV(DeleteFile dv, CharSequence filePath) {
    validateDV(dv, filePath);
    DVKey key = new DVKey(dv.location(), dv.contentOffset());
    byte[] bytes = llapCache.get(key);
    if (bytes != null) {
      llapCache.incrCounter(DeleteCacheCounters.DELETE_CACHE_HIT);
      return PositionDeleteIndex.deserialize(bytes, dv);
    }
    llapCache.incrCounter(DeleteCacheCounters.DELETE_CACHE_MISS);
    bytes = new byte[dv.contentSizeInBytes().intValue()];
    try {
      IOUtil.readFully(loadInputFile.apply(dv), dv.contentOffset(), bytes, 0, bytes.length);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    PositionDeleteIndex index = PositionDeleteIndex.deserialize(bytes, dv);
    putDeletes(key, bytes, dv);
    return index;
  }

  // The checks of BaseDeleteLoader, private there
  private static void validateDV(DeleteFile dv, CharSequence filePath) {
    Preconditions.checkArgument(dv.contentOffset() != null,
        "Invalid DV, offset cannot be null: %s", ContentFileUtil.dvDesc(dv));
    Preconditions.checkArgument(dv.contentSizeInBytes() != null,
        "Invalid DV, length is null: %s", ContentFileUtil.dvDesc(dv));
    Preconditions.checkArgument(dv.contentSizeInBytes() <= Integer.MAX_VALUE,
        "Can't read DV larger than 2GB: %s", dv.contentSizeInBytes());
    Preconditions.checkArgument(filePath.toString().equals(dv.referencedDataFile()),
        "DV is expected to reference %s, not %s", filePath, dv.referencedDataFile());
  }

  /**
   * Loads the deletes of a data file from position delete files. The cache holds an entry per delete file and data
   * file it references. A partition-scoped delete file applies to every data file of its partition but references only
   * some of them, so the data files it references are cached too: a data file it does not reference gets an empty
   * index without a cache lookup, a decode or an entry of its own; the lookup is counted as UNREFERENCED. Otherwise
   * the deletes come from the data file's entry, or the whole delete file is decoded, once per query on a daemon, and
   * the data file's entry and the referenced data files are cached.
   * <p>
   * A file-scoped delete file is attached to its one data file only, so its referenced data files are not cached. The
   * query's referenced data files are one map in the query's cache, fetched once per loader. The decoded file has a
   * key of its own in the query's cache: a reader without the metadata cache (BaseDeleteLoader) caches its indexes
   * under the location. Without the LLAP object cache (hive.llap.object.cache.enabled=false) the query's cache keeps
   * nothing: each loader reads the referenced data files from the metadata cache, and a referenced data file decodes
   * the delete file on every miss.
   * <p>
   * The lookups run on the task's thread. Delete files that neither cache holds are read on Iceberg's delete worker
   * pool when there are several, as BaseDeleteLoader reads them.
   */
  private PositionDeleteIndex getOrReadPositionDeletes(Iterable<DeleteFile> deleteFiles, CharSequence filePath) {
    String dataFile = filePath.toString();
    List<PositionDeleteIndex> indexes = Lists.newArrayList();
    List<DeleteFile> reads = Lists.newArrayList();
    for (DeleteFile deleteFile : deleteFiles) {
      PositionDeleteIndex index = getCachedPositionDeletes(deleteFile, dataFile);
      if (index != null) {
        indexes.add(index);
      } else if (isDecoded(deleteFile)) {
        indexes.add(readPositionDeletes(deleteFile, dataFile));
      } else {
        reads.add(deleteFile);
      }
    }
    if (reads.size() > 1) {
      Iterables.addAll(indexes, execute(reads, deleteFile -> readPositionDeletes(deleteFile, dataFile)));
    } else {
      reads.forEach(deleteFile -> indexes.add(readPositionDeletes(deleteFile, dataFile)));
    }
    return PositionDeleteIndexUtil.merge(indexes);
  }

  // The deletes from the data file's entry, or an empty index for a data file the delete file does not reference;
  // null when the entry is not cached
  private PositionDeleteIndex getCachedPositionDeletes(DeleteFile deleteFile, String dataFile) {
    Set<String> referenced = findReferencedDataFiles(deleteFile);
    if (referenced != null && !referenced.contains(dataFile)) {
      llapCache.incrCounter(DeleteCacheCounters.DELETE_CACHE_UNREFERENCED);
      return emptyIndex(deleteFile, dataFile);
    }
    byte[] bytes = llapCache.get(new PositionDeletesKey(deleteFile.location(), dataFile));
    if (bytes == null) {
      return null;
    }
    llapCache.incrCounter(DeleteCacheCounters.DELETE_CACHE_HIT);
    return DeletionVectors.deserialize(bytes, deleteFile);
  }

  // whether the query's cache holds the decoded delete file
  private boolean isDecoded(DeleteFile deleteFile) {
    try {
      return queryCache != null && queryCache.retrieve(deleteFile.location() + DECODED_KEY_SUFFIX) != null;
    } catch (HiveException e) {
      throw new RuntimeException(e);
    }
  }

  // the deletes of the decoded delete file, cached for the data file
  private PositionDeleteIndex readPositionDeletes(DeleteFile deleteFile, String dataFile) {
    byte[] bytes = getOrDecodePositionDeletes(deleteFile).get(dataFile);
    if (bytes == null) {
      // the delete file does not reference the data file, which was unknown before the decode
      llapCache.incrCounter(DeleteCacheCounters.DELETE_CACHE_UNREFERENCED);
      return emptyIndex(deleteFile, dataFile);
    }
    llapCache.incrCounter(DeleteCacheCounters.DELETE_CACHE_MISS);
    putDeletes(new PositionDeletesKey(deleteFile.location(), dataFile), bytes, deleteFile);
    return DeletionVectors.deserialize(bytes, deleteFile);
  }

  // BaseDeleteLoader's, private there
  private static <I, O> Iterable<O> execute(Iterable<I> objects, Function<I, O> func) {
    Queue<O> output = new ConcurrentLinkedQueue<>();

    Tasks.foreach(objects)
        .executeWith(ThreadPools.getDeleteWorkerPool())
        .stopOnFailure()
        .onFailure((object, exc) -> LOG.error("Failed to process {}", object, exc))
        .run(object -> output.add(func.apply(object)));

    return output;
  }

  // The referenced data files of the query's partition-scoped delete files on this daemon, by delete file location:
  // one map in the query's cache, filled by lookups and decodes
  private Map<String, Set<String>> referencedDataFilesByDeleteFile() {
    return queryCache != null ?
        getOrLoad(CachingDeleteLoader.class.getName() + "#referencedDataFiles", ConcurrentHashMap::new, 0) :
        new ConcurrentHashMap<>();
  }

  // A partition-scoped delete file's referenced data files: from the query's map, else from the metadata cache and
  // then kept in the query's map. Null for a file-scoped delete file, or when unknown: null never means that the
  // delete file references no data file.
  private Set<String> findReferencedDataFiles(DeleteFile deleteFile) {
    if (!isPartitionScoped(deleteFile)) {
      return null;
    }
    Set<String> referenced = referencedDataFiles.get(deleteFile.location());
    if (referenced != null) {
      return referenced;
    }
    byte[] bytes = llapCache.get(new ReferencedDataFilesKey(deleteFile.location()));
    if (bytes == null) {
      return null;
    }
    referenced = SerializationUtil.deserializeFromBytes(bytes);
    referencedDataFiles.putIfAbsent(deleteFile.location(), referenced);
    return referenced;
  }

  // the whole delete file, decoded once per query on a daemon
  private CharSequenceMap<byte[]> getOrDecodePositionDeletes(DeleteFile deleteFile) {
    return queryCache != null ?
        getOrLoad(deleteFile.location() + DECODED_KEY_SUFFIX, () -> decodePositionDeletes(deleteFile),
            deleteFile.recordCount()) :
        decodePositionDeletes(deleteFile);
  }

  /**
   * Decodes a whole position delete file. Serializing optimizes the bitmaps in place, so it has to happen before the
   * indexes are shared. Each index is released once serialized: the decode holds no more than the indexes and one
   * data file's serialized copy.
   * <p>
   * The referenced data files are only published from a complete read, one that read every row of the delete file
   * (its record count): a set that missed a data file the delete file references would drop that data file's deletes.
   * The reader filters no rows, so a read that does not fail is complete; a read that fails throws before the set is
   * built.
   */
  private CharSequenceMap<byte[]> decodePositionDeletes(DeleteFile deleteFile) {
    PositionDeletesReader.Decoded decoded = PositionDeletesReader.read(deleteFile, loadInputFile.apply(deleteFile));
    CharSequenceMap<PositionDeleteIndex> indexes = decoded.indexes();
    CharSequenceMap<byte[]> serialized = CharSequenceMap.create();
    for (CharSequence dataFile : List.copyOf(indexes.keySet())) {
      serialized.put(dataFile, indexes.remove(dataFile).serialize().array());
    }
    if (isPartitionScoped(deleteFile) && decoded.rows() == deleteFile.recordCount()) {
      Set<String> referenced =
          serialized.keySet().stream().map(CharSequence::toString).collect(Collectors.toUnmodifiableSet());
      referencedDataFiles.putIfAbsent(deleteFile.location(), referenced);
      llapCache.put(new ReferencedDataFilesKey(deleteFile.location()), SerializationUtil.serializeToBytes(referenced),
          deleteFile);
    }
    return serialized;
  }

  private static boolean isPartitionScoped(DeleteFile deleteFile) {
    return ContentFileUtil.referencedDataFile(deleteFile) == null;
  }

  private static PositionDeleteIndex emptyIndex(DeleteFile deleteFile, CharSequence filePath) {
    return Deletes.toPositionIndex(filePath, CloseableIterable.<StructLike>empty(), deleteFile);
  }

  // PUT and PUT_BYTES count the entries of data files
  private void putDeletes(Object key, byte[] bytes, DeleteFile deleteFile) {
    if (llapCache.put(key, bytes, deleteFile)) {
      llapCache.incrCounter(DeleteCacheCounters.DELETE_CACHE_PUT);
      llapCache.incrCounter(DeleteCacheCounters.DELETE_CACHE_PUT_BYTES, bytes.length);
    }
  }

  /**
   * The LLAP metadata cache, with the LLAP daemon's configuration it was injected with and the task whose counters its
   * lookups and puts are counted in.
   */
  private static final class LlapDeleteCache {
    private final TaskAttemptContext context;
    private final FileMetadataCache metadataCache;
    private final Configuration cacheConf;
    // Found on the task's thread: in an LLAP daemon every thread keeps the plans it reads in a map of its own, so a
    // pool thread would deserialize the plan again and keep it
    private final MapWork mapWork;

    LlapDeleteCache(TaskAttemptContext context, FileMetadataCache metadataCache, Configuration cacheConf) {
      this.context = context;
      this.metadataCache = metadataCache;
      this.cacheConf = cacheConf;
      this.mapWork = LlapHiveUtils.findMapWork((JobConf) context.getConfiguration());
    }

    byte[] get(Object key) {
      MemoryBufferOrBuffers buffers = metadataCache.getFileMetadata(key);
      if (buffers == null) {
        return null;
      }
      try {
        MemoryBuffer single = buffers.getSingleBuffer();
        MemoryBuffer[] parts = single != null ? new MemoryBuffer[] { single } : buffers.getMultipleBuffers();
        int length = 0;
        for (MemoryBuffer part : parts) {
          length += part.getByteBufferRaw().remaining();
        }
        ByteBuffer bytes = ByteBuffer.allocate(length);
        for (MemoryBuffer part : parts) {
          bytes.put(part.getByteBufferDup());
        }
        return bytes.array();
      } finally {
        metadataCache.decRefBuffer(buffers);
      }
    }

    // Best effort: the deletes are already loaded, so caching them must neither fail nor block the read. A failed put
    // of either kind counts in PUT_FAILED; with task counters, only the first failure of a task is logged at INFO.
    boolean put(Object key, byte[] bytes, DeleteFile deleteFile) {
      try {
        metadataCache.decRefBuffer(
            metadataCache.putFileMetadata(key, ByteBuffer.wrap(bytes), cacheTag(deleteFile), DO_NOT_WAIT));
        return true;
      } catch (RuntimeException e) {
        incrCounter(DeleteCacheCounters.DELETE_CACHE_PUT_FAILED_BYTES, bytes.length);
        if (incrCounter(DeleteCacheCounters.DELETE_CACHE_PUT_FAILED) == 1) {
          LOG.info("Could not cache {}; further failures of this task are logged at DEBUG", key, e);
        } else {
          LOG.debug("Could not cache {}", key, e);
        }
        return false;
      }
    }

    long incrCounter(DeleteCacheCounters counter) {
      return incrCounter(counter, 1);
    }

    // Returns the counter's new value, synchronized so that of the puts that fail on pool threads only the first is
    // logged at INFO. Outside a Tez or MapReduce task there are no task counters: the delta itself is returned, so
    // every failed put is logged at INFO.
    synchronized long incrCounter(DeleteCacheCounters counter, long delta) {
      Counter taskCounter = context.getCounter(counter);
      if (taskCounter == null) {
        return delta;
      }
      taskCounter.increment(delta);
      return taskCounter.getValue();
    }

    private CacheTag cacheTag(DeleteFile deleteFile) {
      return VectorizedParquetRecordReader.cacheTagOfParquetFile(new Path(deleteFile.location()), cacheConf, mapWork);
    }
  }

  private record DVKey(String puffinFile, long offset) {
  }

  private record PositionDeletesKey(String deleteFile, String dataFile) {
  }

  // the metadata cache's key of the data files a partition-scoped delete file references
  @VisibleForTesting
  record ReferencedDataFilesKey(String deleteFile) {
  }
}
