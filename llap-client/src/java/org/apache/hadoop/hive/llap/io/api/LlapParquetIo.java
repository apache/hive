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
import java.util.List;
import java.util.Map;

import javax.annotation.Nullable;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.io.CacheTag;
import org.apache.hadoop.hive.common.io.DataCache.BooleanRef;
import org.apache.hadoop.hive.common.io.encoded.MemoryBufferOrBuffers;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;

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
   * Parquet counterpart of {@link LlapOrcIo#vectorizedReaderForPath}: an LLAP record reader that reads the column
   * chunks of a split of the file through the LLAP data cache. Returns null when this daemon has no native Parquet
   * producer or the reader declines the split (the reason is logged); the caller then reads the split itself.
   * @param path the file to read
   * @param offset start of the split
   * @param length length of the split
   * @param tableIncludedCols the ids of the table columns to read: their positions in the schema {@code conf} carries
   *     ({@code IOConstants.COLUMNS}), as {@code ColumnProjectionUtils.getReadColumnIDs} gives them
   * @param initialDefaults initial default values of the columns the file does not have, by column name
   * @param conf job conf of the read; the {@code SyntheticFileId} it carries, if any, is the cache key of the file
   * @param reporter progress reporter of the task
   */
  @Nullable
  RecordReader<NullWritable, VectorizedRowBatch> vectorizedReaderForPath(Path path, long offset, long length,
      List<Integer> tableIncludedCols, Map<String, Object> initialDefaults, JobConf conf, Reporter reporter)
      throws IOException;
}
