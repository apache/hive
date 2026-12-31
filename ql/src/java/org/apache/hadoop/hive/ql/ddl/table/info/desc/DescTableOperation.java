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

package org.apache.hadoop.hive.ql.ddl.table.info.desc;

import java.io.DataOutputStream;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.google.common.primitives.Longs;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.common.ValidTxnList;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.TableType;
import org.apache.hadoop.hive.metastore.api.AggrStats;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.GetPartitionsRequest;
import org.apache.hadoop.hive.metastore.api.GetProjectionsSpec;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.client.builder.GetPartitionProjectionsSpecBuilder;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.ql.ddl.DDLOperationContext;
import org.apache.hadoop.hive.ql.ddl.ShowUtils;
import org.apache.hadoop.hive.ql.ddl.table.info.desc.formatter.DescTableFormatter;
import org.apache.hadoop.hive.ql.exec.ColumnInfo;
import org.apache.hadoop.hive.ql.ErrorMsg;
import org.apache.hadoop.hive.ql.ddl.DDLOperation;
import org.apache.hadoop.hive.ql.metadata.DummyPartition;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.HiveStorageHandler;
import org.apache.hadoop.hive.ql.metadata.Partition;
import org.apache.hadoop.hive.ql.metadata.PartitionIterable;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.metadata.TableConstraintsInfo;
import org.apache.hadoop.hive.ql.plan.ColStatistics;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.hadoop.hive.ql.stats.StatsUtils;
import org.apache.hadoop.hive.serde.serdeConstants;
import org.apache.hadoop.hive.serde2.Deserializer;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoUtils;

import com.google.common.collect.Lists;

/**
 * Operation process of describing a table.
 */
public class DescTableOperation extends DDLOperation<DescTableDesc> {
  
  public DescTableOperation(DDLOperationContext context, DescTableDesc desc) {
    super(context, desc);
  }

  @Override
  public int execute() throws Exception {
    Table table = getTable();
    Partition part = desc.getPartition();
    final String dbTableName = desc.getDbTableName();

    try (DataOutputStream outStream = ShowUtils.getOutputStream(new Path(desc.getResFile()), context)) {
      LOG.debug("DDLTask: got data for {}", dbTableName);

      List<FieldSchema> cols = new ArrayList<>();
      List<ColumnStatisticsObj> colStats = new ArrayList<>();

      Deserializer deserializer = getDeserializer(table);

      if (desc.getColumnPath() == null) {
        getColumnsNoColumnPath(table, part, cols);
      } else {
        getColumnDataColPathSpecified(table, part, cols, colStats, deserializer);
      }
      fixDecimalColumnTypeName(cols);

      setConstraintsAndStorageHandlerInfo(table);
      handleMaterializedView(table);
      // In case the query is served by HiveServer2, don't pad it with spaces,
      // as HiveServer2 output is consumed by JDBC/ODBC clients.
      boolean isOutputPadded = !SessionState.get().isHiveServerQuery();
      DescTableFormatter formatter = DescTableFormatter.getFormatter(context.getConf());
      formatter.describeTable(context.getConf(), outStream, desc.getColumnPath(), dbTableName, table, part, cols,
          desc.isFormatted(), desc.isExtended(), isOutputPadded, colStats);

      LOG.debug("DDLTask: written data for {}", dbTableName);

    } catch (SQLException e) {
      throw new HiveException(e, ErrorMsg.GENERIC_ERROR, dbTableName);
    }

    return 0;
  }

  private Table getTable() throws HiveException {
    TableName tableName = desc.getTableName();
    Table table = context.getDb().getTable(tableName.getCat(), tableName.getDb(), tableName.getTable(),
        tableName.getTableMetaRef(), false, false, false);
    if (table == null) {
      throw new HiveException(ErrorMsg.INVALID_TABLE, desc.getDbTableName());
    }
    return table;
  }

  private Deserializer getDeserializer(Table table) throws SQLException {
    return table.getDeserializer(true);
  }

  private void getColumnsNoColumnPath(Table table, Partition partition, List<FieldSchema> cols) throws HiveException {
    cols.addAll(partition == null || table.getTableType() == TableType.VIRTUAL_VIEW ?
        table.getCols() : partition.getCols());
    if (!desc.isFormatted()) {
      cols.addAll(table.getPartCols());
    }

    // Fetch partition statistics only for describe extended or formatted.
    if (desc.isExtended() || desc.isFormatted()) {
      boolean disablePartitionStats = !StatsUtils.checkCanProvidePartitionStats(table) || 
          HiveConf.getBoolVar(context.getConf(), HiveConf.ConfVars.HIVE_DESCRIBE_PARTITIONED_TABLE_IGNORE_STATS);
      
      if (table.isPartitioned() && partition == null && !disablePartitionStats) {
        // No partition specified for partitioned table, lets fetch all.
        Map<String, String> tblProps = table.getParameters() == null ?
          new HashMap<>() : table.getParameters();

        Map<String, Long> valueMap = new HashMap<>();
        Map<String, Boolean> stateMap = new HashMap<>();
        for (String stat : StatsSetupConst.SUPPORTED_STATS) {
          valueMap.put(stat, 0L);
          stateMap.put(stat, true);
        }
        int numParts = 0;
        
        if (table.isNonNative()) {
          HiveStorageHandler sh = table.getStorageHandler();
          
          sh.getBasicStatistics(table).forEach((k, v) -> valueMap.put(k, Longs.tryParse(v)));
          numParts = (int) sh.getPartitionNames(table).stream()
              .filter(name -> !DummyPartition.isVoid(name))
              .count();
          
        } else {
          // Only need the partition parameters (stats) and values here, no point in fetching whole
          // Partition object with SD, columns and SerDe info.
          PartitionIterable partitions = getProjectedPartitions(table, "parameters", "values");

          for (Partition p : partitions) {
            Map<String, String> partitionProps = p.getParameters();
            Boolean state = StatsSetupConst.areBasicStatsUptoDate(partitionProps);
            for (String stat : StatsSetupConst.SUPPORTED_STATS) {
              stateMap.put(stat, stateMap.get(stat) && state);
              if (partitionProps != null && partitionProps.get(stat) != null) {
                valueMap.put(stat, valueMap.get(stat) + Long.parseLong(partitionProps.get(stat)));
              }
            }
            numParts++;
          }
        }
        tblProps.put(StatsSetupConst.NUM_PARTITIONS, Integer.toString(numParts));

        for (String stat : StatsSetupConst.SUPPORTED_STATS) {
          StatsSetupConst.setBasicStatsState(tblProps, Boolean.toString(stateMap.get(stat)));
          tblProps.put(stat, valueMap.get(stat).toString());
        }
        table.setParameters(tblProps);
      }
    }
  }

  private void getColumnDataColPathSpecified(Table table, Partition part, List<FieldSchema> cols,
      List<ColumnStatisticsObj> colStats, Deserializer deserializer)
      throws HiveException, MetaException {
    // when column name is specified in describe table DDL, colPath will be db_name.table_name.column_name
    String colName = desc.getColumnPath().split("\\.")[2];
    FieldSchema partitionCol = resolveColumnSchema(table, deserializer, colName, cols);

    if (!desc.isFormatted()) {
      return;
    }

    List<String> colNames = Lists.newArrayList(colName.toLowerCase());

    if (part == null) {
      if (table.isPartitioned() && StatsUtils.checkCanProvideColumnStats(table)) {
        Map<String, String> tableProps = table.getParameters() == null ?
            new HashMap<>() : table.getParameters();
        if (partitionCol != null && !table.hasNonNativePartitionSupport()) {
          addStatsForPartitionKeyColumn(table, colStats, colNames, tableProps, partitionCol);
        } else {
          addStatsForRegularColumn(table, colStats, colName, tableProps);
        }
        table.setParameters(tableProps);
      } else {
        colStats.addAll(context.getDb().getTableColumnStatistics(table, colNames, false));
      }
    } else {
      List<String> partitions = new ArrayList<>();
      String partName = part.getName();
      partitions.add(partName);
      Map<String, List<ColumnStatisticsObj>> partitionColumnStatistics = context.getDb().getPartitionColumnStatistics(
          table.getDbName(), table.getTableName(), partitions, colNames, false);
      List<ColumnStatisticsObj> partitionColStat = partitionColumnStatistics.get(partName);
      if (partitionColStat != null) {
        colStats.addAll(partitionColStat);
      }
    }
  }

  /**
   * Adds the resolved FieldSchema(s) for {@code desc.getColumnPath()} to {@code cols}:
   * partition column, nested xpath traversal (e.g. {@code struct.field}, {@code array.$elem$},
   * {@code map.$key$}/{@code $value$}), or top-level deserializer field.
   *
   * @return the partition FieldSchema if the path is a partition key, otherwise null
   */
  private FieldSchema resolveColumnSchema(Table table, Deserializer deserializer, String colName,
      List<FieldSchema> cols) throws HiveException {
    FieldSchema partitionCol = table.getPartColByName(colName.toLowerCase());
    if (partitionCol != null) {
      cols.add(partitionCol);
      return partitionCol;
    }
    List<FieldSchema> resolved = (desc.getColumnPath().split("\\.").length == 3)
        ? getFilteredFieldsFromDeserializer(table, deserializer, colName)
        : Collections.emptyList();
    if (resolved.isEmpty()) {
      // xpath path OR invalid top-level name — path-traversal handles both
      resolved = Hive.getFieldsFromDeserializer(desc.getColumnPath(), deserializer, context.getConf());
    }
    cols.addAll(resolved);
    return null;
  }

  private List<FieldSchema> getFilteredFieldsFromDeserializer(Table table, Deserializer deserializer,
      String targetColName) throws HiveException {
    List<FieldSchema> allFields = Hive.getFieldsFromDeserializer(table.getTableName(), deserializer, context.getConf());
    List<FieldSchema> filteredFields = new ArrayList<>();
    
    for (FieldSchema field : allFields) {
      if (field.getName() != null && targetColName.equalsIgnoreCase(field.getName())) {
        // The ObjectInspector normalizes column names to lowercase.
        // To ensure the column name casing is same as in query, setting it back.
        field.setName(targetColName);
        filteredFields.add(field);
      }
    }
    
    return filteredFields;
  }

  private void addStatsForPartitionKeyColumn(Table table, List<ColumnStatisticsObj> colStats,
      List<String> colNames, Map<String, String> tableProps, FieldSchema partCol)
      throws HiveException, MetaException {
    // Only partition values are needed for partitions column stats
    PartitionIterable parts = getProjectedPartitions(table, "values");
    ColumnInfo ci = new ColumnInfo(partCol.getName(),
        TypeInfoUtils.getTypeInfoFromTypeString(partCol.getType()), null, false);
    ColStatistics cs = StatsUtils.getColStatsForPartCol(ci, parts, context.getConf());
    ColumnStatisticsData data = new ColumnStatisticsData();
    StatsUtils.fillColumnStatisticsData(data, cs, partCol.getType());
    ColumnStatisticsObj cso = new ColumnStatisticsObj(partCol.getName(), partCol.getType(), data);
    colStats.add(cso);
    StatsSetupConst.setColumnStatsState(tableProps, colNames);
  }

  /**
   * Returns a PartitionIterable over all partitions, fetches specific Partitions struct
   * (hive_metastore.thrift e.g "values", "parameters") instead of full Partition object
   */
  private PartitionIterable getProjectedPartitions(Table table, String... fields)
      throws HiveException {
    GetProjectionsSpec projectionsSpec =
        new GetPartitionProjectionsSpecBuilder().addProjectFieldList(Arrays.asList(fields)).build();
    GetPartitionsRequest request =
        new GetPartitionsRequest(table.getDbName(), table.getTableName(), projectionsSpec, null);
    request.setCatName(table.getCatName());
    return new PartitionIterable(context.getDb(), request, table,
        MetastoreConf.getIntVar(context.getConf(), MetastoreConf.ConfVars.BATCH_RETRIEVE_MAX));
  }

  private void addStatsForRegularColumn(Table table, List<ColumnStatisticsObj> colStats,
      String colName, Map<String, String> tableProps) throws HiveException {
    if (table.isNonNative() && !StatsUtils.isPartitionStats(table, context.getConf())) {
      // the table maintains table-level column statistics only, whose accuracy the table
      // properties already reflect
      colStats.addAll(context.getDb().getTableColumnStatistics(table,
          Lists.newArrayList(colName.toLowerCase()), false));
      return;
    }
    List<String> parts = context.getDb().getPartitionNames(table, (short) -1);
    AggrStats aggrStats = context.getDb().getAggrColStatsFor(table, Lists.newArrayList(colName.toLowerCase()),
        parts, false);
    colStats.addAll(aggrStats.getColStats());

    if (parts.size() == aggrStats.getPartsFound()) {
      StatsSetupConst.setColumnStatsState(tableProps, Lists.newArrayList(colName.toLowerCase()));
    } else {
      StatsSetupConst.removeColumnStatsState(tableProps, Lists.newArrayList(colName.toLowerCase()));
    }
  }

  /**
   * Fix the type name of a column of type decimal w/o precision/scale specified. This makes
   * the describe table show "decimal(10,0)" instead of "decimal" even if the type stored
   * in metastore is "decimal", which is possible with previous hive.
   *
   * @param cols columns that to be fixed as such
   */
  private static void fixDecimalColumnTypeName(List<FieldSchema> cols) {
    for (FieldSchema col : cols) {
      if (serdeConstants.DECIMAL_TYPE_NAME.equals(col.getType())) {
        col.setType(DecimalTypeInfo.getQualifiedName(HiveDecimal.USER_DEFAULT_PRECISION,
            HiveDecimal.USER_DEFAULT_SCALE));
      }
    }
  }

  private void setConstraintsAndStorageHandlerInfo(Table table) throws HiveException {
    if (desc.isExtended() || desc.isFormatted()) {
      Hive hive = context.getDb();
      TableConstraintsInfo tableConstraintsInfo;
      if (table.getCatName() != null && hive.isJdbcCatalog(table.getCatName())) {
        tableConstraintsInfo = new TableConstraintsInfo();
      } else if (table.getCatName() == null) {
        tableConstraintsInfo = hive.getTableConstraints(table.getDbName(), table.getTableName(), false, false);
      } else {
        tableConstraintsInfo = hive.getTableConstraints(table.getCatName(), table.getDbName(),
            table.getTableName(), false, false);
      }
      table.setTableConstraintsInfo(tableConstraintsInfo);
      table.setStorageHandlerInfo(hive.getStorageHandlerInfo(table));
    }
  }

  private void handleMaterializedView(Table table) throws HiveException {
    if (table.isMaterializedView()) {
      table.setOutdatedForRewriting(context.getDb().isOutdatedMaterializedView(
          table,
          table.getMVMetadata().getSourceTableNames(),
          false,
          () -> context.getConf().get(ValidTxnList.VALID_TXNS_KEY),
          SessionState.get().getTxnMgr()));
    }
  }
}
