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

package org.apache.iceberg.mr.hive.writer;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.CachingDeleteLoader;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.DeleteGranularity;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.io.ClusteredDataWriter;
import org.apache.iceberg.io.ClusteredPositionDeleteWriter;
import org.apache.iceberg.io.DataWriteResult;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.FanoutDataWriter;
import org.apache.iceberg.io.FanoutPositionOnlyDeleteWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.PartitioningDVWriter;
import org.apache.iceberg.io.PartitioningWriter;
import org.apache.iceberg.mr.InputFormatConfig;
import org.apache.iceberg.mr.hive.FilesForCommit;
import org.apache.iceberg.mr.hive.writer.WriterBuilder.Context;
import org.apache.iceberg.relocated.com.google.common.base.Suppliers;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.DeleteFileSet;
import org.apache.iceberg.util.Tasks;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings("checkstyle:VisibilityModifier")
abstract class HiveIcebergWriterBase implements HiveIcebergWriter {
  private static final Logger LOG = LoggerFactory.getLogger(HiveIcebergWriterBase.class);

  protected final FileIO io;
  protected final InternalRecordWrapper wrapper;
  protected final Map<Integer, PartitionSpec> specs;
  protected final Map<Integer, PartitionKey> partitionKeys;
  protected final PartitioningWriter writer;

  HiveIcebergWriterBase(Table table, PartitioningWriter writer) {
    this.io = table.io();
    this.wrapper = new InternalRecordWrapper(table.schema().asStruct());
    this.specs = table.specs();
    this.partitionKeys = Maps.newHashMapWithExpectedSize(specs.size());
    this.writer = writer;
  }

  @Override
  public FileIO io() {
    return io;
  }

  @Override
  public void close(boolean abort) throws IOException {
    writer.close();
    FilesForCommit result = files();

    // If abort then remove the unnecessary files
    if (abort) {
      Tasks.foreach(result.allFiles())
          .retry(3)
          .suppressFailureWhenFinished()
          .onFailure((file, exception) -> LOG.debug("Failed on to remove file {} on abort", file, exception))
          .run(file -> io.deleteFile(file.location()));
      LOG.warn("HiveIcebergWriter is closed with abort");
    }

    LOG.info("Created {} data files and {} delete files",
        result.dataFiles().size(), result.deleteFiles().size());
    LOG.debug(result.toString());
  }

  protected PartitionKey partition(Record row, int specId) {
    PartitionKey partitionKey = partitionKeys.computeIfAbsent(specId,
        id -> new PartitionKey(specs.get(id), specs.get(id).schema()));
    partitionKey.partition(wrapper.wrap(row));
    return partitionKey;
  }

  // use a fanout writer only if enabled and the input is unordered and the table is partitioned
  static PartitioningWriter<Record, DataWriteResult> newDataWriter(
      Table table, HiveFileWriterFactory writers, OutputFileFactory files, Context context) {

    FileIO io = table.io();
    boolean useFanoutWriter = context.useFanoutWriter();
    long targetFileSize = context.targetDataFileSize();

    if (table.spec().isPartitioned() && useFanoutWriter) {
      return new FanoutDataWriter<>(writers, files, io, targetFileSize);
    } else {
      return new ClusteredDataWriter<>(writers, files, io, targetFileSize);
    }
  }

  // Use the DV writer for V3+ tables
  // The spec requires position deletes to be ordered by file and position for V2 tables
  // use a fanout writer if the input is unordered no matter whether fanout writers are enabled
  // clustered writers assume that the position deletes are already ordered by file and position
  static PartitioningWriter<PositionDelete<Record>, DeleteWriteResult> newDeleteWriter(
      Table table, Supplier<Map<String, DeleteFileSet>> rewritableDeletes, Configuration conf,
      HiveFileWriterFactory writers, OutputFileFactory files, Context context) {

    FileIO io = table.io();
    boolean inputOrdered = context.inputOrdered();
    long targetFileSize = context.targetDeleteFileSize();
    DeleteGranularity deleteGranularity = context.deleteGranularity();

    if (context.useDVs()) {
      PreviousDeleteLoader loader = new PreviousDeleteLoader(table, rewritableDeletes, conf);
      PartitioningWriter<PositionDelete<Record>, DeleteWriteResult> writer = new PartitioningDVWriter<>(files, loader);
      int threads = conf.getInt(InputFormatConfig.PREVIOUS_DELETES_LOAD_THREAD_POOL_SIZE,
          InputFormatConfig.PREVIOUS_DELETES_LOAD_THREAD_POOL_SIZE_DEFAULT);
      return threads > 1 ? new PreloadingDVWriter<>(writer, loader, threads) : writer;
    }
    // partition-scoped position delete writers do not rewrite previous deletes
    if (inputOrdered) {
      return new ClusteredPositionDeleteWriter<>(writers, files, io, targetFileSize, deleteGranularity);
    } else {
      return new FanoutPositionOnlyDeleteWriter<>(writers, files, io, targetFileSize, deleteGranularity);
    }
  }

  /**
   * Loads the previous deletes of a data file for its DV. The rewritable deletes are read on first use, after the scans
   * have collected them. A position delete file applies to every data file of its partition, so it is decoded once per
   * query and cached: per LLAP daemon, or per container in Tez container mode.
   */
  private static class PreviousDeleteLoader implements Function<CharSequence, PositionDeleteIndex> {
    private final Supplier<Map<String, DeleteFileSet>> deleteFiles;
    private final DeleteLoader deleteLoader;
    private BoundedPreloader<String, PositionDeleteIndex> preloader;

    private PreviousDeleteLoader(Table table, Supplier<Map<String, DeleteFileSet>> deleteFiles, Configuration conf) {
      this.deleteFiles = Suppliers.memoize(deleteFiles::get);
      this.deleteLoader = new CachingDeleteLoader(
          deleteFile -> EncryptingFileIO.combine(table.io(), table.encryption()).newInputFile(deleteFile), conf);
    }

    @Override
    public PositionDeleteIndex apply(CharSequence path) {
      return preloader != null ? preloader.get(path.toString()) : load(path.toString());
    }

    private PositionDeleteIndex load(String path) {
      DeleteFileSet deleteFileSet = deleteFiles.get().get(path);
      if (deleteFileSet == null) {
        return null;
      }
      return deleteLoader.loadPositionDeletes(deleteFileSet, path);
    }

    /**
     * Loads the previous deletes of the data files ahead of their merge, in the given order, on a pool of the task's
     * own: at most two per thread are held ahead of the merge.
     */
    void preload(List<String> mergeOrder, int threads) {
      Map<String, DeleteFileSet> rewritable = deleteFiles.get();
      List<String> withDeletes = mergeOrder.stream().filter(rewritable::containsKey).toList();
      if (withDeletes.size() > 1) {
        LOG.info("Loading the previous deletes of {} data files ahead of their merge on {} threads",
            withDeletes.size(), threads);
        preloader = new BoundedPreloader<>(this::load, withDeletes, threads, "dv-previous-deletes");
      }
    }

    void stopPreload() {
      if (preloader != null) {
        preloader.close();
        preloader = null;
      }
    }
  }

  /**
   * A DV writer that loads the previous deletes of its data files ahead of the DV writer's merge, which takes them one
   * data file at a time: each load is an object store read the writer would otherwise wait for in turn.
   */
  private static class PreloadingDVWriter<T> implements PartitioningWriter<PositionDelete<T>, DeleteWriteResult> {
    private final PartitioningWriter<PositionDelete<T>, DeleteWriteResult> writer;
    private final PreviousDeleteLoader loader;
    private final int threads;
    // the DV writer keeps the deletes of its data files in a hash map by path and merges them in its order: a hash map
    // of the same paths, put in the same order, iterates the same way (any other order only loses the look-ahead)
    private final Map<String, Boolean> mergeOrder = Maps.newHashMap();

    private PreloadingDVWriter(PartitioningWriter<PositionDelete<T>, DeleteWriteResult> writer,
        PreviousDeleteLoader loader, int threads) {
      this.writer = writer;
      this.loader = loader;
      this.threads = threads;
    }

    @Override
    public void write(PositionDelete<T> delete, PartitionSpec spec, StructLike partition) {
      mergeOrder.putIfAbsent(delete.path().toString(), Boolean.TRUE);
      writer.write(delete, spec, partition);
    }

    @Override
    public DeleteWriteResult result() {
      return writer.result();
    }

    @Override
    public void close() throws IOException {
      try {
        if (!mergeOrder.isEmpty()) {
          loader.preload(Lists.newArrayList(mergeOrder.keySet()), threads);
        }
        writer.close();
      } finally {
        loader.stopPreload();
      }
    }
  }

}
