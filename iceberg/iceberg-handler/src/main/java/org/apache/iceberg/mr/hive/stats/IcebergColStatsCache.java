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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.mr.hive.SchemaUtils;
import org.apache.iceberg.puffin.BlobMetadata;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinReader;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;

/**
 * The column statistics read from Puffin files, kept across queries. A statistics file is never rewritten, and a
 * gather writes a new file under a new name, so what a file holds is settled once it is read: the entries are
 * keyed by the file and the field they describe, and never invalidated. Which file a query reads, and whether
 * its partitions are still up to date, is decided per query by the callers as before.
 *
 * <p>An entry is stored without the column name, which is the name the field has in the schema of the query
 * reading it, and every hit is a copy, since the callers change the objects they get.
 */
final class IcebergColStatsCache {

  /** A file's statistics entry of one field: of the whole table where the partition is empty. */
  private record EntryKey(String path, long size, String partition, int fieldId, boolean withVectors) {
  }

  /** A file, by its path and its size: a path names one write only, the size guards against a reused name. */
  private record FileKey(String path, long size) {
  }

  private static volatile Cache<EntryKey, Optional<ColumnStatisticsObj>> entries;
  private static volatile Cache<FileKey, List<BlobMetadata>> footers;

  private IcebergColStatsCache() {
  }

  /**
   * A cache hit skips the read of the file, so with doAs the storage would no longer check the user's access to it.
   */
  static boolean isEnabled(Configuration conf) {
    return HiveConf.getBoolVar(conf, HiveConf.ConfVars.HIVE_ICEBERG_STATS_CACHE_ENABLED) &&
        !HiveConf.getBoolVar(conf, HiveConf.ConfVars.HIVE_SERVER2_ENABLE_DOAS);
  }

  /** The table-level entries of the asked columns the file holds, in the order of the columns. */
  static List<ColumnStatisticsObj> tableEntries(Table table, StatisticsFile statsFile, Collection<String> columns,
      boolean withVectors, Configuration conf) throws Exception {
    Schema schema = table.schema();
    Set<Integer> needed = IcebergColStatsReader.columnFieldIds(schema, columns);
    Cache<EntryKey, Optional<ColumnStatisticsObj>> cache = entries(conf);
    Map<Integer, Optional<ColumnStatisticsObj>> found = Maps.newHashMap();
    List<String> missing = Lists.newArrayList();
    for (int fieldId : needed) {
      Optional<ColumnStatisticsObj> hit = cache.getIfPresent(entryKey(statsFile, "", fieldId, withVectors));
      if (hit != null) {
        found.put(fieldId, hit);
      } else {
        missing.add(schema.findColumnName(fieldId));
      }
    }
    if (!missing.isEmpty()) {
      Map<Integer, Optional<ColumnStatisticsObj>> read = byField(schema,
          IcebergColStatsReader.readOrThrow(table, statsFile, missing, withVectors),
          IcebergColStatsReader.columnFieldIds(schema, missing));
      read.forEach((fieldId, entry) -> cache.put(entryKey(statsFile, "", fieldId, withVectors), entry));
      found.putAll(read);
    }
    List<ColumnStatisticsObj> result = Lists.newArrayListWithCapacity(found.size());
    for (int fieldId : needed) {
      found.get(fieldId).ifPresent(entry -> result.add(named(entry, schema, fieldId)));
    }
    return result;
  }

  /** The partitions the file holds entries of, from its footer. */
  static Set<String> describedPartitions(Table table, StatisticsFile statsFile, Configuration conf) throws Exception {
    Set<String> described = Sets.newHashSet();
    for (BlobMetadata blob : footer(table, statsFile, conf)) {
      String partName = blob.properties().get(IcebergColStatsWriter.PARTITION_PROP);
      if (partName != null) {
        described.add(partName);
      }
    }
    return described;
  }

  /**
   * The partition entries of the asked columns, for the partitions of the file the filter admits, in the order
   * of the file. Only the partitions with an asked field not cached yet are read.
   */
  static Map<String, List<ColumnStatisticsObj>> partEntries(Table table, StatisticsFile statsFile,
      Predicate<String> partitionFilter, Set<String> columns, boolean withVectors, Configuration conf)
      throws Exception {
    Schema schema = table.schema();
    Set<Integer> needed = IcebergColStatsReader.columnFieldIds(schema, columns);
    Cache<EntryKey, Optional<ColumnStatisticsObj>> cache = entries(conf);
    Map<String, Map<Integer, Optional<ColumnStatisticsObj>>> found = Maps.newLinkedHashMap();
    Set<String> missing = Sets.newHashSet();
    for (BlobMetadata blob : footer(table, statsFile, conf)) {
      String partName = blob.properties().get(IcebergColStatsWriter.PARTITION_PROP);
      if (!IcebergColStatsWriter.HIVE_PART_COL_STATS_BLOB_V1.equals(blob.type()) || partName == null ||
          partitionFilter != null && !partitionFilter.test(partName)) {
        continue;
      }
      Map<Integer, Optional<ColumnStatisticsObj>> partition = Maps.newHashMap();
      for (int fieldId : needed) {
        Optional<ColumnStatisticsObj> hit = cache.getIfPresent(entryKey(statsFile, partName, fieldId, withVectors));
        if (hit == null) {
          missing.add(partName);
          break;
        }
        partition.put(fieldId, hit);
      }
      found.put(partName, partition);
    }
    if (!missing.isEmpty()) {
      Map<String, List<ColumnStatisticsObj>> read =
          IcebergColStatsReader.readPart(table, statsFile, missing::contains, columns, withVectors);
      if (!read.keySet().equals(missing)) {
        // the file could not be read: as without the cache, no partition is answered
        return Maps.newLinkedHashMap();
      }
      read.forEach((partName, stats) -> {
        Map<Integer, Optional<ColumnStatisticsObj>> partition = byField(schema, stats, needed);
        partition.forEach((fieldId, entry) -> cache.put(entryKey(statsFile, partName, fieldId, withVectors), entry));
        found.put(partName, partition);
      });
    }
    Map<String, List<ColumnStatisticsObj>> result = Maps.newLinkedHashMap();
    found.forEach((partName, partition) -> {
      List<ColumnStatisticsObj> stats = Lists.newArrayList();
      for (int fieldId : needed) {
        partition.get(fieldId).ifPresent(entry -> stats.add(named(entry, schema, fieldId)));
      }
      result.put(partName, stats);
    });
    return result;
  }

  /** The entries read for the needed fields, by field: an empty one for a field the file holds nothing of. */
  private static Map<Integer, Optional<ColumnStatisticsObj>> byField(Schema schema, List<ColumnStatisticsObj> read,
      Set<Integer> needed) {
    Map<Integer, Optional<ColumnStatisticsObj>> result = Maps.newHashMap();
    for (int fieldId : needed) {
      result.put(fieldId, Optional.empty());
    }
    for (ColumnStatisticsObj entry : read) {
      Types.NestedField field = schema.caseInsensitiveFindField(entry.getColName());
      if (field != null && needed.contains(field.fieldId())) {
        // kept nameless and apart from what the caller gets
        ColumnStatisticsObj kept = entry.deepCopy();
        kept.unsetColName();
        result.put(field.fieldId(), Optional.of(kept));
      }
    }
    return result;
  }

  private static ColumnStatisticsObj named(ColumnStatisticsObj entry, Schema schema, int fieldId) {
    ColumnStatisticsObj copy = entry.deepCopy();
    copy.setColName(SchemaUtils.getColumnName(schema, fieldId));
    return copy;
  }

  private static List<BlobMetadata> footer(Table table, StatisticsFile statsFile, Configuration conf)
      throws Exception {
    FileKey key = new FileKey(statsFile.path(), statsFile.fileSizeInBytes());
    Cache<FileKey, List<BlobMetadata>> cache = footers(conf);
    List<BlobMetadata> blobs = cache.getIfPresent(key);
    if (blobs == null) {
      try (PuffinReader reader = Puffin.read(table.io().newInputFile(statsFile.path()))
          .withFileSize(statsFile.fileSizeInBytes())
          .withFooterSize(statsFile.fileFooterSizeInBytes())
          .build()) {
        blobs = List.copyOf(reader.fileMetadata().blobs());
      }
      cache.put(key, blobs);
    }
    return blobs;
  }

  private static EntryKey entryKey(StatisticsFile statsFile, String partition, int fieldId, boolean withVectors) {
    return new EntryKey(statsFile.path(), statsFile.fileSizeInBytes(), partition, fieldId, withVectors);
  }

  private static Cache<EntryKey, Optional<ColumnStatisticsObj>> entries(Configuration conf) {
    Cache<EntryKey, Optional<ColumnStatisticsObj>> result = entries;
    if (result == null) {
      synchronized (IcebergColStatsCache.class) {
        result = entries;
        if (result == null) {
          // sized at the first use, like the other caches of the process
          result = Caffeine.newBuilder()
              .maximumWeight(HiveConf.getSizeVar(conf, HiveConf.ConfVars.HIVE_ICEBERG_STATS_CACHE_MAX_SIZE))
              .weigher((EntryKey key, Optional<ColumnStatisticsObj> entry) ->
                  key.path().length() + key.partition().length() + entry.map(IcebergColStatsCache::weight).orElse(0))
              .build();
          entries = result;
        }
      }
    }
    return result;
  }

  private static Cache<FileKey, List<BlobMetadata>> footers(Configuration conf) {
    Cache<FileKey, List<BlobMetadata>> result = footers;
    if (result == null) {
      synchronized (IcebergColStatsCache.class) {
        result = footers;
        if (result == null) {
          // a footer lists a blob per partition, so the files are bounded by the blobs they list
          result = Caffeine.newBuilder()
              .maximumWeight(HiveConf.getSizeVar(conf, HiveConf.ConfVars.HIVE_ICEBERG_STATS_CACHE_MAX_SIZE) / 1024)
              .weigher((FileKey key, List<BlobMetadata> blobs) -> 1 + blobs.size())
              .build();
          footers = result;
        }
      }
    }
    return result;
  }

  /** About the bytes an entry holds: a fixed part, and the distinct-value vector and histogram it may carry. */
  @VisibleForTesting
  static int weight(ColumnStatisticsObj entry) {
    int weight = 64;
    ColumnStatisticsData data = entry.getStatsData();
    if (data == null || data.getSetField() == null) {
      return weight;
    }
    switch (data.getSetField()) {
      case LONG_STATS:
        weight += length(data.getLongStats().getBitVectors()) + length(data.getLongStats().getHistogram());
        break;
      case DOUBLE_STATS:
        weight += length(data.getDoubleStats().getBitVectors()) + length(data.getDoubleStats().getHistogram());
        break;
      case DECIMAL_STATS:
        weight += length(data.getDecimalStats().getBitVectors()) + length(data.getDecimalStats().getHistogram());
        break;
      case DATE_STATS:
        weight += length(data.getDateStats().getBitVectors()) + length(data.getDateStats().getHistogram());
        break;
      case TIMESTAMP_STATS:
        weight += length(data.getTimestampStats().getBitVectors()) +
            length(data.getTimestampStats().getHistogram());
        break;
      case STRING_STATS:
        weight += length(data.getStringStats().getBitVectors());
        break;
      case BINARY_STATS:
        weight += length(data.getBinaryStats().getBitVectors());
        break;
      default:
        break;
    }
    return weight;
  }

  private static int length(byte[] bytes) {
    return bytes == null ? 0 : bytes.length;
  }

  @VisibleForTesting
  static void reset() {
    synchronized (IcebergColStatsCache.class) {
      entries = null;
      footers = null;
    }
  }
}
