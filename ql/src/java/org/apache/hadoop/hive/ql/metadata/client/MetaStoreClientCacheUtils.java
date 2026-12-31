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

package org.apache.hadoop.hive.ql.metadata.client;

import com.github.benmanes.caffeine.cache.Cache;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hive.common.ValidWriteIdList;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.Warehouse;
import org.apache.hadoop.hive.metastore.api.AggrStats;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.ForeignKeysRequest;
import org.apache.hadoop.hive.metastore.api.ForeignKeysResponse;
import org.apache.hadoop.hive.metastore.api.GetPartitionNamesPsRequest;
import org.apache.hadoop.hive.metastore.api.GetPartitionNamesPsResponse;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesRequest;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesResult;
import org.apache.hadoop.hive.metastore.api.GetPartitionsPsWithAuthRequest;
import org.apache.hadoop.hive.metastore.api.GetPartitionsPsWithAuthResponse;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.CheckConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.CheckConstraintsResponse;
import org.apache.hadoop.hive.metastore.api.DefaultConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.DefaultConstraintsResponse;
import org.apache.hadoop.hive.metastore.api.NotNullConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.NotNullConstraintsResponse;
import org.apache.hadoop.hive.metastore.api.AllTableConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.AllTableConstraintsResponse;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionSpec;
import org.apache.hadoop.hive.metastore.api.PartitionsByExprRequest;
import org.apache.hadoop.hive.metastore.api.PartitionsStatsRequest;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysResponse;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.TableValidWriteIds;
import org.apache.hadoop.hive.metastore.api.UniqueConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.UniqueConstraintsResponse;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.util.IncrementalObjectSizeEstimator;
import org.apache.hadoop.hive.ql.util.IncrementalObjectSizeEstimator.ObjectEstimator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class MetaStoreClientCacheUtils {
  private static final Logger LOG = LoggerFactory.getLogger(MetaStoreClientCacheUtils.class);

  /**
   * KeyType is used to differentiate the request types. More types can be added in future.
   * We added the unique classes that are part of the key for each request as well as the
   * class of the value stored in the cache: At initialization time, they will be registered
   * within the size estimator, which will be used to estimate the size of the objects
   * within the cache.
   */
  public enum KeyType {
    // String <-- getConfigValueInternal(String name, String defaultValue)
    CONFIG_VALUE(String.class),
    // Database <-- getDatabaseInternal(String catalogName, String databaseName)
    DATABASE(Database.class, String.class, String.class),
    // Table <-- getTableInternal(GetTableRequest req)
    TABLE(Table.class, GetTableRequest.class),
    // Table <-- getTable(GetTableRequest req), across queries, by the request without the table id and the
    // TableVersionRegistry version (HiveMetaStoreClientWithLocalCache)
    TABLE_BY_VERSION(Table.class, GetTableRequest.class, Long.class),
    // AllTableConstraintsResponse <-- getAllTableConstraints(AllTableConstraintsRequest req), across queries,
    // by the request and the TableVersionRegistry version (HiveMetaStoreClientWithLocalCache)
    ALL_TABLE_CONSTRAINTS_BY_VERSION(AllTableConstraintsResponse.class, AllTableConstraintsRequest.class, Long.class),
    // Table <-- any getTable(GetTableRequest req) answered at compile time, by String catName, dbName, tblName.
    // Used by HiveMetaStoreClientWithLocalCache for the table id and the transactional check.
    TABLE_BY_NAME(Table.class, String.class),
    // NoSuchObjectException message <-- getTable(GetTableRequest req), by String catName, dbName, tblName
    TABLE_NOT_FOUND(String.class, String.class),
    // PrimaryKeysResponse <-- getPrimaryKeysInternal(PrimaryKeysRequest req)
    PRIMARY_KEYS(PrimaryKeysResponse.class, PrimaryKeysRequest.class),
    // ForeignKeysResponse <-- getForeignKeysInternal(ForeignKeysRequest req)
    FOREIGN_KEYS(ForeignKeysResponse.class, ForeignKeysRequest.class),
    // UniqueConstraintsResponse <-- getUniqueConstraintsInternal(UniqueConstraintsRequest req)
    UNIQUE_CONSTRAINTS(UniqueConstraintsResponse.class, UniqueConstraintsRequest.class),
    // NotNullConstraintsResponse <-- getNotNullConstraintsInternal(NotNullConstraintsRequest req)
    NOT_NULL_CONSTRAINTS(NotNullConstraintsResponse.class, NotNullConstraintsRequest.class),
    // AllTableConstraintsResponse <-- getAllTableConstraints(AllTableConstraintsRequest req)
    // CheckConstraintsResponse <-- getCheckConstraints(CheckConstraintsRequest req)
    CHECK_CONSTRAINTS(CheckConstraintsResponse.class, CheckConstraintsRequest.class),
    // DefaultConstraintsResponse <-- getDefaultConstraints(DefaultConstraintsRequest req)
    DEFAULT_CONSTRAINTS(DefaultConstraintsResponse.class, DefaultConstraintsRequest.class),
    ALL_TABLE_CONSTRAINTS(AllTableConstraintsResponse.class, AllTableConstraintsRequest.class),
    // TableStatsResult <-- getTableColumnStatisticsInternal(TableStatsRequest rqst)
    // Stored individually as:
    // ColumnStatisticsObj <-- String dbName, String tblName, List<string> colNames,
    //      String catName, String validWriteIdList, String engine, long id, (TableWatermark tw ?)
    TABLE_COLUMN_STATS(ColumnStatisticsObj.class, String.class, long.class, TableWatermark.class),
    // AggrStats <-- getAggrStatsForInternal(PartitionsStatsRequest req), (TableWatermark tw ?)
    AGGR_COL_STATS(AggrStats.class, PartitionsStatsRequest.class, TableWatermark.class),
    // AggrStats <-- getAggrStatsForInternal(PartitionsStatsRequest req), TableWatermark tw
    // Stored per set of partitions (the request without colNames), with the aggregate of each column
    // fetched so far, so that other columns over the same partitions fetch only the missing ones
    AGGR_COL_STATS_BY_COLUMN(AggrColStatsByColumn.class, PartitionsStatsRequest.class, TableWatermark.class),
    // PartitionsWrapper <-- getPartitionsByExprInternal(PartitionsByExprRequest req), (TableWatermark tw ?)
    PARTITIONS_BY_EXPR(PartitionsWrapper.class, PartitionsByExprRequest.class, TableWatermark.class),
    // PartitionSpecsWrapper <-- getPartitionsSpecByExprInternal(PartitionsByExprRequest req), (TableWatermark tw ?)
    PARTITIONS_SPEC_BY_EXPR(PartitionSpecsWrapper.class, PartitionsByExprRequest.class, TableWatermark.class),
    // PartitionNamesWrapper <-- listPartitionNamesInternal(String catName, String dbName, String tableName,
    //       int maxParts), (TableWatermark tw ?)
    LIST_PARTITIONS_ALL(PartitionNamesWrapper.class, String.class, int.class, TableWatermark.class),
    // List<String> <-- listPartitionNamesInternal(String catName, String dbName, String tableName,
    //       List<String> partVals, int maxParts)
    LIST_PARTITIONS(String.class, int.class),
    // GetPartitionNamesPsResponse <-- listPartitionNamesRequestInternal(GetPartitionNamesPsRequest req)
    LIST_PARTITIONS_REQ(GetPartitionNamesPsResponse.class, GetPartitionNamesPsRequest.class),
    // List<Partition> <- listPartitionsWithAuthInfoInternal(String catName, String dbName, String tableName,
    //      int maxParts, String userName, List<String> groupNames)
    LIST_PARTITIONS_AUTH_INFO_ALL(org.apache.hadoop.hive.metastore.api.Partition.class, String.class, int.class),
    // List<Partition> <- listPartitionsWithAuthInfoInternal(String catName, String dbName, String tableName,
    //      List<String> partialPvals, int maxParts, String userName, List<String> groupNames)
    LIST_PARTITIONS_AUTH_INFO(org.apache.hadoop.hive.metastore.api.Partition.class, String.class, int.class),
    // Partition <-- getPartitionWithAuthInfo(String catName, String dbName, String tableName,
    //      List<String> pvals, String userName, List<String> groupNames)
    PARTITION_WITH_AUTH_INFO(org.apache.hadoop.hive.metastore.api.Partition.class, String.class),
    // GetPartitionsPsWithAuthResponse <- listPartitionsWithAuthInfoRequestInternal(GetPartitionsPsWithAuthRequest req)
    LIST_PARTITIONS_AUTH_INFO_REQ(GetPartitionsPsWithAuthResponse.class, GetPartitionsPsWithAuthRequest.class),
    // GetPartitionsByNamesResult <-- getPartitionsByNamesInternal(GetPartitionsByNamesRequest gpbnr)
    // Stored individually as:
    // Partition <-- String db_name, String tbl_name, List<String> partValues, boolean get_col_stats,
    //      List<String> processorCapabilities, String processorIdentifier, String engine,
    //      String validWriteIdList, (TableWatermark tw ?)
    PARTITIONS_BY_NAMES(Partition.class, String.class, boolean.class, TableWatermark.class),
    // GetValidWriteIdsResponse <-- getValidWriteIdsInternal(GetValidWriteIdsRequest rqst)
    // Stored individually as:
    // TableValidWriteIds <-- String fullTableName, String validTxnList, long writeId
    VALID_WRITE_IDS(TableValidWriteIds.class, String.class, long.class),
    // ValidWriteIdList <-- String fullTableName, (optional) long writeId
    VALID_WRITE_ID(ValidWriteIdList.class, String.class, long.class),
    // TableId <- String fullTableName
    TABLE_ID(Long.class, String.class);

    public final List<Class<?>> keyClasses;
    public final Class<?> valueClass;

    KeyType(Class<?> valueClass, Class<?>... keyClasses) {
      this.keyClasses = Collections.unmodifiableList(Arrays.asList(keyClasses));
      this.valueClass = valueClass;
    }
  }

  /**
   * CacheKey objects are used as key for the cache.
   */
  public static class CacheKey {
    KeyType IDENTIFIER;
    List<Object> obj;

    public CacheKey(KeyType IDENTIFIER, Object... objs) {
      this.IDENTIFIER = IDENTIFIER;
      this.obj = Collections.unmodifiableList(Arrays.asList(objs));
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      CacheKey cacheKey = (CacheKey) o;
      return IDENTIFIER == cacheKey.IDENTIFIER &&
          Objects.equals(obj, cacheKey.obj);
    }

    @Override
    public int hashCode() {
      return Objects.hash(IDENTIFIER, obj);
    }

    @Override
    public String toString() {
      return "CacheKey {" + IDENTIFIER.name() + " @@ " + obj.toString() + "}";
    }
  }

  public static int getWeight(CacheKey key, Object val, HashMap<Class<?>, ObjectEstimator> sizeEstimator) {
    IncrementalObjectSizeEstimator.ObjectEstimator keySizeEstimator = sizeEstimator.get(key.getClass());
    IncrementalObjectSizeEstimator.ObjectEstimator valSizeEstimator = sizeEstimator.get(key.IDENTIFIER.valueClass);
    int keySize = keySizeEstimator.estimate(key, sizeEstimator);
    int valSize = valSizeEstimator.estimate(val, sizeEstimator);
    if (LOG.isDebugEnabled()) {
      LOG.debug("Cache entry weight - key: {}, value: {}, total: {}", keySize, valSize, keySize + valSize);
    }
    return keySize + valSize;
  }

  public static CacheKey tableByNameKey(String catName, String dbName, String tblName) {
    return new CacheKey(KeyType.TABLE_BY_NAME, catName, StringUtils.lowerCase(dbName), StringUtils.lowerCase(tblName));
  }

  public static String getQueryId() {
    try {
      return Hive.get().getConf().get(HiveConf.ConfVars.HIVE_QUERY_ID.varname);
    } catch (HiveException e) {
      LOG.error("Error getting query id. Query level and Global HMS caching will be disabled", e);
      return null;
    }
  }

  /**
   * The aggregate column statistics of one table over one set of partitions, by column. A column aggregate
   * depends on that column's partition statistics only, so aggregates fetched by different requests combine.
   * partsFound of a request is compared to the number of partitions only: it equals that number exactly when
   * it does for every column, so the combined value is the minimum over the requested columns.
   */
  public static class AggrColStatsByColumn {
    // column name -> aggregate; no entry for a column without statistics
    private final Map<String, ColumnStatisticsObj> colStats;
    // column name -> partsFound of the request that fetched the column
    private final Map<String, Long> partsFound;

    public AggrColStatsByColumn(Map<String, ColumnStatisticsObj> colStats, Map<String, Long> partsFound) {
      this.colStats = colStats;
      this.partsFound = partsFound;
    }

    public static AggrColStatsByColumn of(List<String> colNames, AggrStats aggrStats) {
      Map<String, ColumnStatisticsObj> colStats = new HashMap<>();
      for (ColumnStatisticsObj colStat : aggrStats.getColStats()) {
        colStats.put(colStat.getColName(), colStat);
      }
      Map<String, Long> partsFound = new HashMap<>();
      for (String colName : colNames) {
        partsFound.put(colName, aggrStats.getPartsFound());
      }
      return new AggrColStatsByColumn(colStats, partsFound);
    }

    public List<String> missing(List<String> colNames) {
      List<String> missing = new ArrayList<>();
      for (String colName : colNames) {
        if (!partsFound.containsKey(colName) && !missing.contains(colName)) {
          missing.add(colName);
        }
      }
      return missing;
    }

    public AggrColStatsByColumn merge(AggrColStatsByColumn other) {
      Map<String, ColumnStatisticsObj> mergedColStats = new HashMap<>(colStats);
      mergedColStats.putAll(other.colStats);
      Map<String, Long> mergedPartsFound = new HashMap<>(partsFound);
      mergedPartsFound.putAll(other.partsFound);
      return new AggrColStatsByColumn(mergedColStats, mergedPartsFound);
    }

    /** The AggrStats of colNames, which must all be fetched already, in the order of colNames. */
    public AggrStats aggrStats(List<String> colNames) {
      List<ColumnStatisticsObj> result = new ArrayList<>();
      long minPartsFound = colNames.isEmpty() ? 0 : Long.MAX_VALUE;
      for (String colName : colNames) {
        ColumnStatisticsObj colStat = colStats.get(colName);
        if (colStat != null) {
          result.add(colStat);
        }
        minPartsFound = Math.min(minPartsFound, partsFound.get(colName));
      }
      return new AggrStats(result, minPartsFound);
    }
  }

  /* This class is needed so the size estimator can work properly. */
  public static class PartitionNamesWrapper {
    public final List<String> partitionNames;

    public PartitionNamesWrapper(List<String> partitionNames) {
      this.partitionNames = partitionNames;
    }
  }

  public static class PartitionsWrapper {
    public final List<Partition> partitions;
    public final boolean hasUnknownPartition;

    public PartitionsWrapper(List<Partition> partitions, boolean hasUnknownPartition) {
      this.partitions = partitions;
      this.hasUnknownPartition = hasUnknownPartition;
    }
  }

  public static class PartitionSpecsWrapper {
    public final List<PartitionSpec> partitionSpecs;
    public final boolean hasUnknownPartition;

    public PartitionSpecsWrapper(List<PartitionSpec> partitionSpecs, boolean hasUnknownPartition) {
      this.partitionSpecs = partitionSpecs;
      this.hasUnknownPartition = hasUnknownPartition;
    }
  }

  /**
   * Wrapper to create a cache around a Caffeine Cache.
   */
  public static class CacheWrapper implements CacheI {
    final Cache<CacheKey, Object> c;

    public CacheWrapper(Cache<CacheKey, Object> c) {
      this.c = c;
    }

    @Override
    public void put(Object k, Object v) {
      c.put((CacheKey) k, v);
    }

    @Override
    public Object get(Object k) {
      return c.getIfPresent((CacheKey) k);
    }
  }

  /**
   * Cache interface.
   */
  public interface CacheI {
    void put(Object k, Object v);

    Object get(Object k);
  }

  /**
   * Internal class to identify uniquely a Table.
   */
  public static class TableWatermark {
    final String validWriteIdList;
    final long tableId;
    // the TableVersionRegistry version, for a table with no write ids
    final Long version;

    public TableWatermark(String validWriteIdList, long tableId) {
      this(validWriteIdList, tableId, null);
    }

    public TableWatermark(String validWriteIdList, long tableId, Long version) {
      this.validWriteIdList = validWriteIdList;
      this.tableId = tableId;
      this.version = validWriteIdList != null ? null : version;
    }

    public boolean isValid() {
      return (validWriteIdList != null || version != null) && tableId != -1;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      TableWatermark that = (TableWatermark) o;
      return tableId == that.tableId &&
          Objects.equals(validWriteIdList, that.validWriteIdList) &&
          Objects.equals(version, that.version);
    }

    @Override
    public int hashCode() {
      return Objects.hash(validWriteIdList, tableId, version);
    }

    @Override
    public String toString() {
      return "TableWatermark {" + tableId + " @@ " + (validWriteIdList != null ? validWriteIdList : "v" + version) +
          "}";
    }
  }

  public interface Supplier<T, E extends Throwable> {
    T get() throws E;
  }

  /**
   * Auxiliary functions
   */

  public static Pair<List<ColumnStatisticsObj>, List<String>> getTableColumnStatisticsCache(
      CacheI cache, String catName, String dbName, String tableName, List<String> colNames, String engine,
      String validWriteIdList, TableWatermark watermark) {
    List<String> colStatsMissing = new ArrayList<>();
    List<ColumnStatisticsObj> colStats = new ArrayList<>();
    for (String colName : colNames) {
      CacheKey cacheKey = new CacheKey(KeyType.TABLE_COLUMN_STATS, watermark, dbName, tableName, colName,
          catName, validWriteIdList, engine, -1);
      ColumnStatisticsObj v = (ColumnStatisticsObj) cache.get(cacheKey);
      if (v == null) {
        colStatsMissing.add(colName);
      } else {
        if (watermark == null) {
          LOG.debug(
              "Query level HMS cache: method=getTableColumnStatisticsInternal, dbName={}, tblName={}, colName={}",
              dbName, tableName, colName);
        } else {
          LOG.debug(
              "HS2 level HMS cache: method=getTableColumnStatisticsInternal, dbName={}, tblName={}, colName={}",
              dbName, tableName, colName);
        }
        colStats.add(v);
      }
    }
    return Pair.of(colStats, colStatsMissing);
  }

  public static void loadTableColumnStatisticsCache(CacheI cache, List<ColumnStatisticsObj> colStats,
      String catName, String dbName, String tableName, String engine, String validWriteIdList,
      TableWatermark watermark) {
    for (ColumnStatisticsObj colStat : colStats) {
      CacheKey cacheKey = new CacheKey(KeyType.TABLE_COLUMN_STATS, watermark, dbName, tableName,
          colStat.getColName(), catName, validWriteIdList, engine, -1);
      cache.put(cacheKey, colStat);
    }
  }

  public static List<ColumnStatisticsObj> computeTableColumnStatisticsFinal(List<String> originalColNames,
      List<ColumnStatisticsObj> colStats, List<ColumnStatisticsObj> newColStats) {
    List<ColumnStatisticsObj> result = new ArrayList<>();
    int i = 0, j = 0;
    for (String colName : originalColNames) {
      if (i >= colStats.size() || j >= newColStats.size()) {
        break;
      }
      if (colStats.get(i).getColName().equals(colName)) {
        result.add(colStats.get(i));
        i++;
      } else if (newColStats.get(j).getColName().equals(colName)) {
        result.add(newColStats.get(j));
        j++;
      }
    }
    while (i < colStats.size()) {
      result.add(colStats.get(i));
      i++;
    }
    while (j < newColStats.size()) {
      result.add(newColStats.get(j));
      j++;
    }
    return result;
  }

  /**
   * The key of the aggregate column statistics of a table over a set of partitions. It does not have the columns:
   * those are cached individually inside the entry.
   */
  public static CacheKey aggrColStatsCacheKey(String catName, String dbName, String tblName, List<String> partNames,
      String engine, String validWriteIdList, TableWatermark watermark) {
    PartitionsStatsRequest req = new PartitionsStatsRequest(dbName, tblName, Collections.emptyList(), partNames);
    req.setEngine(engine);
    req.setCatName(catName);
    req.setValidWriteIdList(validWriteIdList);
    return new CacheKey(KeyType.AGGR_COL_STATS_BY_COLUMN, watermark, req);
  }

  /**
   * @return the cached aggregates, or null, and the columns of colNames they do not have
   */
  public static Pair<AggrColStatsByColumn, List<String>> getAggrColStatsCache(CacheI cache, CacheKey cacheKey,
      List<String> colNames) {
    AggrColStatsByColumn cached = (AggrColStatsByColumn) cache.get(cacheKey);
    List<String> missing = cached == null ? colNames : cached.missing(colNames);
    if (missing.isEmpty()) {
      LOG.debug("HS2 level HMS cache: method=getAggrStatsForInternal, key={}", cacheKey);
    }
    return Pair.of(cached, missing);
  }

  /**
   * Adds the aggregates fetched for the missing columns to the entry. It merges rather than puts: a concurrent
   * query may have added other columns meanwhile.
   * @return the aggregates fetched
   */
  public static AggrColStatsByColumn loadAggrColStatsCache(Cache<CacheKey, Object> cache, CacheKey cacheKey,
      List<String> missing, AggrStats fetched) {
    AggrColStatsByColumn byColumn = AggrColStatsByColumn.of(missing, fetched);
    cache.asMap().merge(cacheKey, byColumn,
        (old, added) -> ((AggrColStatsByColumn) old).merge((AggrColStatsByColumn) added));
    return byColumn;
  }

  /**
   * @param cached the aggregates found in the cache, or null
   * @param fetched the aggregates fetched for the columns missing there, or null if none were
   * @return the AggrStats of colNames, in their order
   */
  public static AggrStats computeAggrColStatsFinal(List<String> colNames, AggrColStatsByColumn cached,
      AggrColStatsByColumn fetched) {
    AggrColStatsByColumn all = cached == null ? fetched : cached;
    if (cached != null && fetched != null) {
      all = cached.merge(fetched);
    }
    return all.aggrStats(colNames);
  }

  public static Pair<List<Partition>, List<String>> getPartitionsByNamesCache(CacheI cache,
      GetPartitionsByNamesRequest rqst, TableWatermark watermark) throws MetaException {
    List<String> partitionsMissing = new ArrayList<>();
    List<Partition> partitions = new ArrayList<>();
    for (String partitionName : rqst.getNames()) {
      CacheKey cacheKey = new CacheKey(KeyType.PARTITIONS_BY_NAMES, watermark,
          rqst.getDb_name(), rqst.getTbl_name(), Warehouse.getPartValuesFromPartName(partitionName),
          rqst.isGet_col_stats(), rqst.getProcessorCapabilities(), rqst.getProcessorIdentifier(),
          rqst.getEngine(), rqst.getValidWriteIdList());
      Partition v = (Partition) cache.get(cacheKey);
      if (v == null) {
        partitionsMissing.add(partitionName);
      } else {
        if (watermark == null) {
          LOG.debug(
              "Query level HMS cache: method=getPartitionsByNamesInternal, dbName={}, tblName={}, partitionName={}",
              rqst.getDb_name(), rqst.getTbl_name(), partitionName);
        } else {
          LOG.debug(
              "HS2 level HMS cache: method=getPartitionsByNamesInternal, dbName={}, tblName={}, partitionName={}",
              rqst.getDb_name(), rqst.getTbl_name(), partitionName);
        }
        partitions.add(v);
      }
    }
    return Pair.of(partitions, partitionsMissing);
  }

  public static List<Partition> loadPartitionsByNamesCache(CacheI cache,
      GetPartitionsByNamesResult r, GetPartitionsByNamesRequest rqst, TableWatermark watermark) {
    List<Partition> newPartitions = new ArrayList<>();
    for (Partition partition : r.getPartitions()) {
      CacheKey cacheKey = new CacheKey(KeyType.PARTITIONS_BY_NAMES, watermark,
          rqst.getDb_name(), rqst.getTbl_name(), partition.getValues(),
          rqst.isGet_col_stats(), rqst.getProcessorCapabilities(), rqst.getProcessorIdentifier(),
          rqst.getEngine(), rqst.getValidWriteIdList());
      cache.put(cacheKey, partition);
      newPartitions.add(partition);
    }
    return newPartitions;
  }

  public static GetPartitionsByNamesResult computePartitionsByNamesFinal(GetPartitionsByNamesRequest rqst,
      List<Partition> partitions, List<Partition> newPartitions) throws MetaException {
    List<Partition> result = new ArrayList<>();
    int i = 0, j = 0;
    for (String partitionName : rqst.getNames()) {
      if (i >= partitions.size() || j >= newPartitions.size()) {
        break;
      }
      List<String> pv = Warehouse.getPartValuesFromPartName(partitionName);
      if (partitions.get(i).getValues().equals(pv)) {
        result.add(partitions.get(i));
        i++;
      } else if (newPartitions.get(j).getValues().equals(pv)) {
        result.add(newPartitions.get(j));
        j++;
      }
    }
    while (i < partitions.size()) {
      result.add(partitions.get(i));
      i++;
    }
    while (j < newPartitions.size()) {
      result.add(newPartitions.get(j));
      j++;
    }
    return new GetPartitionsByNamesResult(result);
  }
}
