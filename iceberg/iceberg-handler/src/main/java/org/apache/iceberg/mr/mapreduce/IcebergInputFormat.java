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

package org.apache.iceberg.mr.mapreduce;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.FileUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.llap.LlapHiveUtils;
import org.apache.hadoop.hive.ql.metadata.AuthorizationException;
import org.apache.hadoop.hive.ql.metadata.HiveUtils;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.DataTableScan;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.IncrementalAppendScan;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Scan;
import org.apache.iceberg.ScanTaskGroup;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SerializableTable;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SystemConfigs;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.mr.Catalogs;
import org.apache.iceberg.mr.InputFormatConfig;
import org.apache.iceberg.mr.hive.HiveTableUtil;
import org.apache.iceberg.mr.hive.writer.RewritableDeletes;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SerializationUtil;
import org.apache.iceberg.util.TableScanUtil;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generic Mrv2 InputFormat API for Iceberg.
 *
 * @param <T> T is the in memory data model which can either be Pig tuples, Hive rows. Default is Iceberg records
 */
public class IcebergInputFormat<T> extends InputFormat<Void, T> {
  private static final Logger LOG = LoggerFactory.getLogger(IcebergInputFormat.class);
  // TezMapReduceSplitsGrouper.TEZ_GROUPING_SPLIT_MAX_SIZE and its default (Tez is not a compile dependency)
  private static final String TEZ_GROUPING_SPLIT_MAX_SIZE = "tez.grouping.max-size";
  private static final long TEZ_GROUPING_SPLIT_MAX_SIZE_DEFAULT = 1024 * 1024 * 1024L;

  private static TableScan createTableScan(Table table, Configuration conf, Table serverSidePinTable) {
    TableScan scan = table.newScan();

    if (HiveTableUtil.hasExplicitScanSnapshotBinding(conf)) {
      long snapshotId = -1;
      try {
        snapshotId = conf.getLong(InputFormatConfig.SNAPSHOT_ID, -1);
      } catch (NumberFormatException e) {
        String version = conf.get(InputFormatConfig.SNAPSHOT_ID);
        Table refsTable = serverSidePinTable != null ? serverSidePinTable : table;
        SnapshotRef ref = refsTable.refs().get(version);
        if (ref == null) {
          throw new RuntimeException("Cannot find matching snapshot ID or reference name for version " + version);
        }
        snapshotId = ref.snapshotId();
      }
      String refName = conf.get(InputFormatConfig.OUTPUT_TABLE_SNAPSHOT_REF);
      if (StringUtils.isNotEmpty(refName)) {
        String ref = HiveUtils.getTableSnapshotRef(refName);
        scan = serverSidePinTable != null ?
            HiveTableUtil.pinServerSideScanRefToSerializedTable(serverSidePinTable, ref, scan) :
            scan.useRef(ref);
      }
      if (snapshotId != -1) {
        scan = scan.useSnapshot(snapshotId);
      }

      long asOfTime = conf.getLong(InputFormatConfig.AS_OF_TIMESTAMP, -1);
      if (asOfTime != -1) {
        scan = scan.asOfTime(asOfTime);
      }
    } else if (serverSidePinTable != null) {
      scan = HiveTableUtil.pinServerSideScanToSerializedTable(conf, serverSidePinTable, scan);
    }

    return scan;
  }

  private static IncrementalAppendScan createIncrementalAppendScan(Table table, Configuration conf) {
    long fromSnapshot = conf.getLong(InputFormatConfig.SNAPSHOT_ID_INTERVAL_FROM, -1);
    return table.newIncrementalAppendScan().fromSnapshotExclusive(fromSnapshot);
  }

  // In case of LLAP-based execution we ask Iceberg not to combine multiple fileScanTasks into one split.
  // This is so that cache affinity can work, and each file(split) is executed/cached on always the same LLAP daemon.
  private static boolean cacheAffinity(Configuration conf) {
    MapWork mapWork = LlapHiveUtils.findMapWork((JobConf) conf);
    return mapWork != null && mapWork.getCacheAffinity();
  }

  private static <T extends Scan<T, FileScanTask, CombinedScanTask>> T applyConfig(
      Configuration conf, T scanToConfigure) {

    T scan = scanToConfigure.caseSensitive(
        conf.getBoolean(InputFormatConfig.CASE_SENSITIVE, InputFormatConfig.CASE_SENSITIVE_DEFAULT));

    long splitSize = conf.getLong(InputFormatConfig.SPLIT_SIZE, 0);
    if (splitSize > 0) {
      scan = scan.option(TableProperties.SPLIT_SIZE, String.valueOf(splitSize));
    }

    if (cacheAffinity(conf)) {
      // Iceberg splits logically consist of buckets, where the bucket size equals to openFileCost setting if the files
      // assigned to such bucket are smaller. This is how Iceberg would combine multiple files into one split, so here
      // we need to enforce the bucket size to be equal to split size to avoid file combination.
      Long openFileCost = splitSize > 0 ? splitSize : TableProperties.SPLIT_SIZE_DEFAULT;
      scan = scan.option(TableProperties.SPLIT_OPEN_FILE_COST, String.valueOf(openFileCost));
    }
    //  TODO: Currently, this projection optimization stored on scan is not being used effectively on Hive side, as
    //   Hive actually uses conf to propagate the projected columns to let the final reader to read the only
    //   projected columns data. See IcebergInputFormat::readSchema(Configuration conf, Table table, boolean
    //   caseSensitive). But we can consider using this projection optimization stored on scan in the future when
    //   needed.
    Schema readSchema = InputFormatConfig.readSchema(conf);
    if (readSchema != null) {
      scan = scan.project(readSchema);
    } else {
      String[] selectedColumns = InputFormatConfig.selectedColumns(conf);
      if (selectedColumns != null) {
        scan = scan.select(selectedColumns);
      }
    }

    // TODO add a filter parser to get rid of Serialization
    Expression filter = SerializationUtil.deserializeFromBase64(conf.get(InputFormatConfig.FILTER_EXPRESSION));
    if (filter != null) {
      // In order to prevent the filter expression to be attached to every file scan task generated we call
      // ignoreResiduals() here. The passed in filter will still be effective during split generation.
      // On the execution side residual expressions will be mined from the passed job conf.
      scan = scan.filter(filter).ignoreResiduals();
    }
    return scan;
  }

  @Override
  public List<InputSplit> getSplits(JobContext context) {
    Configuration conf = context.getConfiguration();
    String tableIdentifier = conf.get(InputFormatConfig.TABLE_IDENTIFIER);
    Table serializedTable = HiveTableUtil.deserializeTable(conf, tableIdentifier);

    final ExecutorService workerPool =
        ThreadPools.newFixedThreadPool("iceberg-plan-worker-pool",
            conf.getInt(SystemConfigs.WORKER_THREAD_POOL_SIZE.propertyKey(), ThreadPools.WORKER_THREAD_POOL_SIZE));
    try {
      if (HiveTableUtil.shouldReloadForServerSideScanPlanning(conf, serializedTable)) {
        Catalog catalog = Catalogs.loadCatalog(conf, HiveTableUtil.resolveCatalogName(conf))
            .orElseThrow(() -> new IllegalStateException(
                "Iceberg catalog is required for REST server-side scan planning"));
        try (CloseableGroup closer = new CloseableGroup()) {
          closer.setSuppressCloseFailure(true);
          if (catalog instanceof AutoCloseable closeable) {
            closer.addCloseable(closeable);
          }
          Table planningTable = catalog.loadTable(TableIdentifier.parse(tableIdentifier));
          HiveTableUtil.checkAndSetIoConfig(conf, planningTable);
          return planInputSplits(planningTable, conf, workerPool, tableIdentifier, serializedTable);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }


      Table table = serializedTable != null ? serializedTable : Catalogs.loadTable(conf);
      return planInputSplits(table, conf, workerPool, tableIdentifier, null);
    } finally {
      workerPool.shutdown();
    }
  }

  private List<InputSplit> planInputSplits(
      Table table,
      Configuration conf,
      ExecutorService workerPool,
      String tableIdentifier,
      Table serverSidePinTable) {
    String resolvedTableIdentifier = tableIdentifier;
    if (StringUtils.isBlank(resolvedTableIdentifier)) {
      resolvedTableIdentifier = table.name();
      conf.set(InputFormatConfig.TABLE_IDENTIFIER, resolvedTableIdentifier);
    }
    String serializedTableKey = InputFormatConfig.SERIALIZED_TABLE_PREFIX + resolvedTableIdentifier;
    if (conf.get(serializedTableKey) == null) {
      Table toSerialize = serverSidePinTable != null ? serverSidePinTable : table;
      conf.set(serializedTableKey, SerializationUtil.serializeToBase64(toSerialize));
    }
    List<InputSplit> splits = Lists.newArrayList();
    boolean applyResidual = !conf.getBoolean(InputFormatConfig.SKIP_RESIDUAL_FILTERING, false);
    InputFormatConfig.InMemoryDataModel model = conf.getEnum(InputFormatConfig.IN_MEMORY_DATA_MODEL,
        InputFormatConfig.InMemoryDataModel.GENERIC);

    long fromVersion = conf.getLong(InputFormatConfig.SNAPSHOT_ID_INTERVAL_FROM, -1);
    Scan<? extends Scan, FileScanTask, CombinedScanTask> scan;
    RewritableDeletes.Collector rewritableDeletes;
    if (fromVersion != -1) {
      scan = applyConfig(conf, createIncrementalAppendScan(table, conf));
      rewritableDeletes = null;
    } else {
      TableScan tableScan = applyConfig(conf, createTableScan(table, conf, serverSidePinTable));
      // null unless a DV writer of the job writes to this table
      rewritableDeletes =
          RewritableDeletes.collector(conf.get(InputFormatConfig.TABLE_IDENTIFIER), tableScan.snapshot(), conf);
      scan = tableScan;
    }
    scan = scan.planWith(workerPool);

    boolean allowDataFilesWithinTableLocationOnly =
        conf.getBoolean(HiveConf.ConfVars.HIVE_ICEBERG_ALLOW_DATAFILES_IN_TABLE_LOCATION_ONLY.varname,
            HiveConf.ConfVars.HIVE_ICEBERG_ALLOW_DATAFILES_IN_TABLE_LOCATION_ONLY.defaultBoolVal);
    Path tableLocation = new Path(conf.get(InputFormatConfig.TABLE_LOCATION));

    generateInputSplits(scan, table, conf, taskGroup -> {
      if (applyResidual && model == InputFormatConfig.InMemoryDataModel.HIVE) {
        // TODO: We do not support residual evaluation for HIVE and PIG in memory data model yet
        checkResiduals(taskGroup);
      }
      if (allowDataFilesWithinTableLocationOnly) {
        validateFileLocations(taskGroup, tableLocation);
      }
      if (rewritableDeletes != null) {
        taskGroup.tasks().forEach(rewritableDeletes::add);
      }
      splits.add(new IcebergSplit(conf, taskGroup));
    });
    if (rewritableDeletes != null) {
      rewritableDeletes.write(conf);
    }

    // If enabled, do not serialize FileIO hadoop config to decrease split size
    // However, do not skip serialization for metatable queries, because some metadata tasks cache the IO object and we
    // wouldn't be able to inject the config into these tasks on the deserializer-side, unlike for standard queries
    if (scan instanceof DataTableScan) {
      HiveTableUtil.checkAndSkipIoConfigSerialization(conf, table);
    }
    return splits;
  }

  private static void validateFileLocations(ScanTaskGroup<FileScanTask> split, Path tableLocation) {
    for (FileScanTask fileScanTask : split.tasks()) {
      if (!FileUtils.isPathWithinSubtree(new Path(fileScanTask.file().location()), tableLocation)) {
        throw new AuthorizationException("The table contains paths which are outside the table location");
      }
    }
  }

  private static void generateInputSplits(Scan<?, FileScanTask, CombinedScanTask> scan, Table table,
      Configuration conf, Consumer<ScanTaskGroup<FileScanTask>> consumer) {
    String[] groupingPartitionColumns = conf.getStrings(InputFormatConfig.GROUPING_PARTITION_COLUMNS);
    int parallelism = adaptiveSplitParallelism(table, conf);
    if (groupingPartitionColumns == null && parallelism == 0) {
      try (CloseableIterable<CombinedScanTask> tasksIterable = scan.planTasks()) {
        tasksIterable.forEach(consumer);
      } catch (IOException e) {
        throw new UncheckedIOException(String.format("Failed to close table scan: %s", scan), e);
      }
      return;
    }
    try (CloseableIterable<FileScanTask> taskIterable = scan.planFiles()) {
      final List<FileScanTask> tasks = Lists.newArrayList(taskIterable);
      long splitSize = scan.targetSplitSize();
      long openFileCost = scan.splitOpenFileCost();
      if (parallelism > 0) {
        splitSize = adaptiveSplitSize(tasks, parallelism, splitSize, conf);
        openFileCost = cacheAffinity(conf) ? splitSize : openFileCost;
      }
      if (groupingPartitionColumns == null) {
        // what scan.planTasks() does, at the adapted split size
        TableScanUtil.planTasks(TableScanUtil.splitFiles(CloseableIterable.withNoopClose(tasks), splitSize),
            splitSize, scan.splitLookback(), openFileCost).forEach(consumer);
      } else {
        final StructType groupingKeyType = Partitioning.groupingKeyType(
            table.schema().select(groupingPartitionColumns), table.specs().values());
        TableScanUtil.planTaskGroups(tasks, splitSize, scan.splitLookback(), openFileCost, groupingKeyType)
            .forEach(consumer);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(String.format("Failed to close table scan: %s", scan), e);
    }
  }

  /**
   * The number of slots the split size of a scan adapts to, or 0 to keep the scan's own split size: the split size of a
   * data table adapts unless it is configured (iceberg.mr.split.size or the table's read.split.target-size), or
   * adaptive sizing is disabled (iceberg.mr.split.adaptive-size.enabled, else the table's
   * read.split.adaptive-size.enabled).
   */
  private static int adaptiveSplitParallelism(Table table, Configuration conf) {
    Map<String, String> properties = table.properties();
    boolean enabled = conf.getBoolean(InputFormatConfig.ADAPTIVE_SPLIT_SIZE_ENABLED, PropertyUtil.propertyAsBoolean(
        properties, TableProperties.ADAPTIVE_SPLIT_SIZE_ENABLED, TableProperties.ADAPTIVE_SPLIT_SIZE_ENABLED_DEFAULT));
    boolean configured =
        conf.getLong(InputFormatConfig.SPLIT_SIZE, 0) > 0 || properties.containsKey(TableProperties.SPLIT_SIZE);
    // a metadata table arrives serialized from Hive, or loaded by name (e.g. "db.tbl.files") otherwise
    boolean metadataTable =
        table instanceof SerializableTable.SerializableMetadataTable || table instanceof BaseMetadataTable;
    if (!enabled || configured || metadataTable) {
      return 0;
    }
    return Math.max(conf.getInt(InputFormatConfig.SPLIT_PARALLELISM, 0), 0);
  }

  /**
   * The split size of a scan whose splits Tez groups into tasks of up to tez.grouping.max-size. Tez fills a task to a
   * bound somewhat below that size, so two splits of half of it never share a task, and a file without split offsets,
   * cut into splits of the scan's split size, runs as many tasks as splits. The split is therefore the task size,
   * shrunk by Iceberg's adaptive rule until the scan fills its slots, and never smaller than the scan's own split size.
   */
  private static long adaptiveSplitSize(List<FileScanTask> tasks, int parallelism, long scanSplitSize,
      Configuration conf) {
    long scanSize = tasks.stream().mapToLong(FileScanTask::sizeBytes).sum();
    long taskSize = conf.getLong(TEZ_GROUPING_SPLIT_MAX_SIZE, TEZ_GROUPING_SPLIT_MAX_SIZE_DEFAULT);
    long splitSize = Math.max(scanSplitSize, TableScanUtil.adjustSplitSize(scanSize, parallelism, taskSize));
    LOG.debug("Split size {} for {} bytes over {} slots (task size {}, scan split size {})", splitSize, scanSize,
        parallelism, taskSize, scanSplitSize);
    return splitSize;
  }

  private static void checkResiduals(ScanTaskGroup<FileScanTask> task) {
    task.tasks().forEach(fileScanTask -> {
      Expression residual = fileScanTask.residual();
      if (residual != null && !residual.equals(Expressions.alwaysTrue())) {
        throw new UnsupportedOperationException(
            String.format(
                "Filter expression %s is not completely satisfied. Additional rows " +
                    "can be returned not satisfied by the filter expression", residual));
      }
    });
  }

  @Override
  public RecordReader<Void, T> createRecordReader(InputSplit split, TaskAttemptContext context) {
    return split instanceof IcebergMergeSplit ?
        new IcebergMergeRecordReader<>() : new IcebergRecordReader<>();
  }
}
