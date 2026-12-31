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

package org.apache.hadoop.hive.llap.io.api;

import java.io.IOException;
import java.util.Map;
import java.util.SortedMap;

import javax.annotation.Nullable;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.io.CacheTag;
import org.apache.hadoop.hive.common.io.DataCache.BooleanRef;
import org.apache.hadoop.hive.common.io.encoded.MemoryBufferOrBuffers;
import org.apache.hadoop.mapred.JobConf;

/**
 * The Parquet-specific half of {@link LlapIo}, reached through {@link LlapIo#parquet()}. The
 * counterpart of {@link LlapOrcIo}; a vectorized-reader-for-path method belongs here too, and
 * will land with the Iceberg caller that needs it.
 */
public interface LlapParquetIo {

  /**
   * Returns the metadata buffers associated with the Parquet file on the given path.
   * Content is either obtained from cache, or from disk if there is a cache miss.
   * @param path the path to open the file by on a miss: the inode path from
   *             {@code HdfsUtils.getFileIdPath} when {@code fileKey} is an HDFS inode id, so the
   *             footer cached under that key is read from the same inode as the data
   * @param conf jobConf
   * @param tag cache tag of the file, computed by the caller from its name path - an inode path
   *            carries no table or partition to compute one from. Optional; untagged footers are
   *            not covered when the cache is purged by table.
   * @param fileKey fileId of the Parquet file (either the Long fileId of HDFS or the SyntheticFileId).
   *                Optional, if it is not provided, it will be generated, see:
   *                org.apache.hadoop.hive.ql.io.HdfsUtils#getFileId()
   *                A miss takes a SyntheticFileId's length as the file's length and looks up no status.
   * @param cacheHit optional out-parameter; when supplied, its {@code value} field is written
   *                 with {@code true} on a cache hit and {@code false} on a miss, so the caller
   *                 (which lives in llap-server and holds {@code QueryFragmentCounters}) can bump
   *                 {@code METADATA_CACHE_HIT} / {@code METADATA_CACHE_MISS} for the LLAP IO summary.
   * @return
   * @throws IOException
   */
  MemoryBufferOrBuffers getFooterBuffersFromCache(Path path, JobConf conf, @Nullable CacheTag tag,
      @Nullable Object fileKey, @Nullable BooleanRef cacheHit) throws IOException;

  /**
   * Hands {@code reader} the given bloom filters of the Parquet file on the given path, reading and caching
   * the ones the cache does not hold yet. They stay locked while it reads, so the allocations for the
   * missing ones cannot evict them, and are released when it returns.
   *
   * @param path the path to open the file by on a miss, as for {@link #getFooterBuffersFromCache}
   * @param conf job conf
   * @param tag cache tag of the file, computed by the caller from its name path. Optional.
   * @param fileKey fileId of the Parquet file (either the Long fileId of HDFS or the SyntheticFileId)
   * @param ranges offset to length of every wanted bloom filter, as the footer records them
   * @param reader reads the filters, keyed by offset
   * @return what {@code reader} returns
   */
  <T> T readBloomFiltersFromCache(Path path, JobConf conf, @Nullable CacheTag tag, Object fileKey,
      SortedMap<Long, Integer> ranges, CachedRangesReader<T> reader) throws IOException;

  /** Reads cached ranges of a file, keyed by offset, while the cache holds them locked. */
  @FunctionalInterface
  interface CachedRangesReader<T> {
    T read(Map<Long, MemoryBufferOrBuffers> ranges) throws IOException;
  }
}
