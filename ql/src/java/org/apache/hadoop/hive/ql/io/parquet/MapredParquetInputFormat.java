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
package org.apache.hadoop.hive.ql.io.parquet;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Stopwatch;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathFilter;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.hive.common.FileUtils;
import org.apache.hadoop.hive.common.io.DataCache;
import org.apache.hadoop.hive.common.io.FileMetadataCache;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedInputFormatInterface;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedSupport;
import org.apache.hadoop.hive.ql.io.InputFormatChecker;
import org.apache.hadoop.hive.ql.io.LlapCacheOnlyInputFormatInterface;
import org.apache.hadoop.hive.ql.io.parquet.read.DataWritableReadSupport;
import org.apache.hadoop.hive.ql.io.parquet.read.ParquetRecordReaderWrapper;
import org.apache.hadoop.io.ArrayWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapreduce.security.TokenCache;
import org.apache.hadoop.util.functional.FutureIO;
import org.apache.hadoop.util.functional.RemoteIterators;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.hadoop.mapreduce.lib.input.FileInputFormat.shrinkStatus;


/**
 * A Parquet InputFormat for Hive (with the deprecated package mapred).
 */
public class MapredParquetInputFormat extends FileInputFormat<NullWritable, ArrayWritable>
  implements InputFormatChecker, VectorizedInputFormatInterface, LlapCacheOnlyInputFormatInterface {

  private static final Logger LOG = LoggerFactory.getLogger(MapredParquetInputFormat.class);

  private final ParquetInputFormat<ArrayWritable> realInput;

  private final transient VectorizedParquetInputFormat vectorizedSelf;

  public MapredParquetInputFormat() {
    this(new ParquetInputFormat<ArrayWritable>(DataWritableReadSupport.class));
  }

  protected MapredParquetInputFormat(final ParquetInputFormat<ArrayWritable> inputFormat) {
    this.realInput = inputFormat;
    vectorizedSelf = new VectorizedParquetInputFormat();
  }

  /**
   * Lists the input paths as {@link FileInputFormat} does, on {@code hive.compute.splits.num.threads} threads, but
   * without its glob, which on an object store costs a HEAD and a LIST per partition directory before the directory's
   * own LIST. Hive's input paths are no patterns: partition names escape the glob characters.
   */
  @Override
  protected FileStatus[] listStatus(JobConf job) throws IOException {
    Path[] dirs = getInputPaths(job);
    if (dirs.length == 0) {
      throw new IOException("No input paths specified in job");
    }
    // As FileInputFormat does: Tez gets the tokens with the DAG, a job submitted through HCatalog gets them here.
    TokenCache.obtainTokensForNamenodes(job.getCredentials(), dirs, job);
    boolean recursive = job.getBoolean(INPUT_DIR_RECURSIVE, false);
    PathFilter jobFilter = getInputPathFilter(job);
    PathFilter filter = path -> FileUtils.HIDDEN_FILES_PATH_FILTER.accept(path)
        && (jobFilter == null || jobFilter.accept(path));

    Stopwatch stopwatch = Stopwatch.createStarted();
    int numThreads = HiveConf.getIntVar(job, HiveConf.ConfVars.HIVE_COMPUTE_SPLITS_NUM_THREADS);
    // Named after the caller: the Tez AM lists the inputs of several vertices at once.
    ExecutorService pool = Executors.newFixedThreadPool(numThreads, Thread.ofPlatform().daemon()
        .name(Thread.currentThread().getName() + " Parquet-ListStatus-", 0).factory());
    try {
      Queue<Future<List<FileStatus>>> listings = new ArrayDeque<>();
      for (Path dir : dirs) {
        listings.add(pool.submit(() -> listDirectory(dir.getFileSystem(job), dir, filter)));
      }
      List<FileStatus> result = new ArrayList<>();
      while (!listings.isEmpty()) {
        for (FileStatus status : FutureIO.awaitFuture(listings.remove())) {
          if (recursive && status.isDirectory()) {
            listings.add(pool.submit(() -> listSubdirectory(job, status.getPath(), filter)));
          } else {
            result.add(status);
          }
        }
      }
      LOG.info("Listed {} input files under {} input paths on {} threads in {} ms", result.size(), dirs.length,
          numThreads, stopwatch.elapsed(TimeUnit.MILLISECONDS));
      return result.toArray(new FileStatus[0]);
    } finally {
      // Drops the listings still queued after a failure and waits for the running ones to stop.
      pool.shutdownNow();
      pool.close();
    }
  }

  /** The files and subdirectories of a directory that the filter accepts; an input path that is a file gives itself. */
  private static List<FileStatus> listDirectory(FileSystem fs, Path dir, PathFilter filter) throws IOException {
    RemoteIterator<LocatedFileStatus> accepted = RemoteIterators.filteringRemoteIterator(
        fs.listLocatedStatus(dir), status -> filter.accept(status.getPath()));
    return RemoteIterators.toList(RemoteIterators.mappingRemoteIterator(accepted, status -> shrinkStatus(status)));
  }

  private static List<FileStatus> listSubdirectory(JobConf job, Path dir, PathFilter filter) throws IOException {
    FileSystem fs = dir.getFileSystem(job);
    try {
      return listDirectory(fs, dir, filter);
    } catch (FileNotFoundException e) {
      // Rethrows it, unless the file system may list directories that don't exist.
      FileUtil.maybeIgnoreMissingDirectory(fs, dir, e);
      return List.of();
    }
  }

  @SuppressWarnings({ "unchecked", "rawtypes" })
  @Override
  public org.apache.hadoop.mapred.RecordReader<NullWritable, ArrayWritable> getRecordReader(
      final org.apache.hadoop.mapred.InputSplit split,
      final org.apache.hadoop.mapred.JobConf job,
      final org.apache.hadoop.mapred.Reporter reporter
      ) throws IOException {
    try {
      if (Utilities.getIsVectorized(job)) {
        LOG.debug("Using vectorized record reader");
        return (RecordReader) vectorizedSelf.getRecordReader(split, job, reporter);
      }
      else {
        LOG.debug("Using row-mode record reader");
        return new ParquetRecordReaderWrapper(realInput, split, job, reporter);
      }
    } catch (final InterruptedException e) {
      throw new RuntimeException("Cannot create a RecordReaderWrapper", e);
    }
  }

  @Override
  public void injectCaches(
      FileMetadataCache metadataCache, DataCache dataCache, Configuration cacheConf) {
    vectorizedSelf.injectCaches(metadataCache, dataCache, cacheConf);
  }

  @Override
  public boolean validateInput(FileSystem fs, HiveConf conf, List<FileStatus> files)
      throws IOException {
    if (files.size() <= 0) return false;

    // The simple validity check is to see if the file is of size 0 or not.
    // Other checks maybe added in the future.
    for (FileStatus file : files) {
      if (file.getLen() == 0) return false;
    }

    return true;
  }

  @Override
  public VectorizedSupport.Support[] getSupportedFeatures() {
    return new VectorizedSupport.Support[] { VectorizedSupport.Support.DECIMAL_64 };
  }
}
