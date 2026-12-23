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

package org.apache.hadoop.hive.ql.parse;

import static org.apache.hadoop.hive.ql.metadata.HiveUtils.unparseIdentifier;
import static org.apache.hadoop.hive.ql.metadata.VirtualColumn.PARTITION_NAME;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import org.apache.hadoop.hive.common.HiveStatsUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.conf.VariableSubstitution;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.ErrorMsg;
import org.apache.hadoop.hive.ql.QueryProperties;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.HiveUtils;
import org.apache.hadoop.hive.ql.metadata.Partition;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.plan.HiveOperation;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.hadoop.hive.ql.session.SessionState.LogHelper;
import org.apache.hadoop.hive.ql.stats.ColStatsProcessor.ColumnStatsField;
import org.apache.hadoop.hive.ql.stats.ColStatsProcessor.ColumnStatsType;
import org.apache.hadoop.hive.ql.stats.StatsUtils;
import org.apache.hadoop.hive.serde.serdeConstants;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector.Category;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ColumnStatsSemanticAnalyzer.
 * Handles semantic analysis and rewrite for gathering column statistics both at the level of a
 * partition and a table. Note that table statistics are implemented in SemanticAnalyzer.
 *
 */
public class ColumnStatsSemanticAnalyzer extends SemanticAnalyzer {
  private static final Logger LOG = LoggerFactory
      .getLogger(ColumnStatsSemanticAnalyzer.class);
  private static final LogHelper CONSOLE = new LogHelper(LOG);

  private ASTNode originalTree;
  private ASTNode rewrittenTree;
  private String rewrittenQuery;

  private Context ctx;
  private boolean isRewritten;

  private boolean isTableLevel;
  private FieldSchemas rewrittenColumnSchemas;
  private Table tbl;

  public ColumnStatsSemanticAnalyzer(QueryState queryState) throws SemanticException {
    super(queryState);
  }

  private boolean shouldRewrite(ASTNode tree) {
    boolean rwt = false;
    if (tree.getChildCount() > 1) {
      ASTNode child0 = (ASTNode) tree.getChild(0);
      ASTNode child1;
      if (child0.getToken().getType() == HiveParser.TOK_TAB) {
        child0 = (ASTNode) child0.getChild(0);
        if (child0.getToken().getType() == HiveParser.TOK_TABNAME) {
          child1 = (ASTNode) tree.getChild(1);
          if (child1.getToken().getType() == HiveParser.KW_COLUMNS) {
            rwt = true;
          }
        }
      }
    }
    return rwt;
  }

  /**
   * Get the Field Schemas of the columns that support column statistics.
   */
  private static FieldSchemas getStatsEligibleFieldSchemas(Table tbl) {
    List<FieldSchema> result = new ArrayList<>();
    List<FieldSchema> colsToLookUp = tbl.hasNonNativePartitionSupport() ? tbl.getAllCols() : tbl.getCols();
    for (FieldSchema col : colsToLookUp) {
      String type = col.getType();
      TypeInfo typeInfo = TypeInfoUtils.getTypeInfoFromTypeString(type);
      boolean isSupported = ColumnStatsAutoGatherContext.isColumnSupported(typeInfo.getCategory(), () -> typeInfo);
      if (isSupported) {
        result.add(col);
      }
    }
    return new FieldSchemas(result);
  }

  private List<String> getExplicitColumnNamesFromAst(ASTNode tree) throws SemanticException {
    // The parser stores this statement as three pieces in order: which table (or partition) to
    // analyze, a flag that this is column-level stats (not scanning the whole table for table
    // stats alone), then the listed column names from "FOR COLUMNS (a, b, ...)". That layout is the reason
    // we expect exactly three children and read the identifiers from the last one.
    if (tree.getChildCount() != 3) {
      throw new SemanticException("Internal error. Expected number of children of ASTNode should be 3. Found : "
          + tree.getChildCount());
    }
    int numCols = tree.getChild(2).getChildCount();
    List<String> colName = new ArrayList<>(numCols);
    for (int i = 0; i < numCols; i++) {
      colName.add(getUnescapedName((ASTNode) tree.getChild(2).getChild(i)));
    }
    return colName;
  }

  private void handlePartialPartitionSpec(Map<String, String> partSpec, ColumnStatsAutoGatherContext context) throws
    SemanticException {

    // If user has fully specified partition, validate that partition exists
    int partValsSpecified = 0;
    for (String partKey : partSpec.keySet()) {
      partValsSpecified += partSpec.get(partKey) == null ? 0 : 1;
    }
    try {
      // for static partition, it may not exist when HIVE_STATS_COL_AUTOGATHER is
      // set to true. A table partitioned outside the metastore keeps no partition there to find.
      if (context == null && partValsSpecified > 0 && !tbl.hasNonNativePartitionSupport()) {
        if ((partValsSpecified == tbl.getPartitionKeys().size())
            && (db.getPartition(tbl, partSpec, false, null, false) == null)) {
          throw new SemanticException(ErrorMsg.COLUMNSTATSCOLLECTOR_INVALID_PARTITION.getMsg()
              + " : " + partSpec);
        }
      }
    } catch (HiveException he) {
      throw new SemanticException(ErrorMsg.COLUMNSTATSCOLLECTOR_INVALID_PARTITION.getMsg() + " : "
          + partSpec);
    }

    // User might have only specified partial list of partition keys, in which case add other partition keys in partSpec
    List<String> partKeys = Utilities.getColumnNamesFromFieldSchema(tbl.getPartCols());
    for (String partKey : partKeys) {
      if (!partSpec.containsKey(partKey)) {
        partSpec.put(partKey, null);
      }
    }

    // Check if user have erroneously specified non-existent partitioning columns
    for (String partKey : partSpec.keySet()) {
      if (!partKeys.contains(partKey)) {
        throw new SemanticException(ErrorMsg.COLUMNSTATSCOLLECTOR_INVALID_PART_KEY.getMsg() + " : " + partKey);
      }
    }
  }

  /** The predicate naming the partitions an ANALYZE was pointed at, empty when it named none. */
  private static CharSequence genPartitionPredicate(Table tbl, Map<String, String> partSpec, HiveConf conf) {
    if (partSpec == null || partSpec.values().stream().noneMatch(Objects::nonNull)) {
      return "";
    }
    return new StringBuilder(" where ").append(
      partSpec.entrySet().stream()
        .filter(part -> part.getValue() != null)
        .map(part -> unparseIdentifier(part.getKey(), conf) + " = "
            + genPartValueString(getColTypeOf(tbl, part.getKey()), part.getValue()))
        .collect(Collectors.joining(" and "))
    );
  }

  private static CharSequence genPartitionClause(Table tbl, Map<String, String> partSpec, HiveConf conf) {
    return genPartitionPredicate(tbl, partSpec, conf) + " group by " +
        tbl.getPartColNames().stream().map(col -> unparseIdentifier(col, conf))
            .collect(Collectors.joining(", "));
  }

  /**
   * Narrows the scan to the partitions of the current spec the statement named, which it has. A value
   * predicate names rows, not partitions, so on its own it reaches into a partition of any spec
   * holding a row that carries the value, and a group formed of those would describe that partition
   * by part of what it holds. The partitions of one spec share its transforms, so applying them to
   * the value named holds every row of each partition named, and prunes what the scan reads.
   */
  private static CharSequence genNamedPartitionClause(Table tbl, Map<String, String> named, HiveConf conf)
      throws SemanticException {
    List<Partition> partitions = tbl.getStorageHandler().getPartitions(tbl, named, true);
    if (partitions.isEmpty()) {
      throw new SemanticException(
          ErrorMsg.COLUMNSTATSCOLLECTOR_INVALID_PARTITION.getMsg() + " : " + named);
    }
    String scanned = partitions.stream()
        .map(Partition::getName)
        .map(name -> genPartValueString(serdeConstants.STRING_TYPE_NAME, name))
        .collect(Collectors.joining(", ",
            " where " + unparseIdentifier(PARTITION_NAME.getName(), conf) + " in (", ")"));
    String pruned = partitionValuePredicate(tbl, named, conf);
    return pruned.isEmpty() ? scanned : scanned + " and " + pruned;
  }

  /** The partition columns the statement gave a value, which are the ones it named. */
  private static Map<String, String> namedPartitionValues(Map<String, String> partSpec) {
    return partSpec == null ? Collections.emptyMap() :
        partSpec.entrySet().stream()
            .filter(part -> part.getValue() != null)
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  /**
   * What the named partitions hold, as their spec decides it: the transform of a partition field
   * takes the same value for every row of the partition, so comparing it against the transform of
   * the value named keeps all of them.
   */
  private static String partitionValuePredicate(Table tbl, Map<String, String> named, HiveConf conf) {
    return tbl.getStorageHandler().getPartitionTransformSpec(tbl).stream()
        .filter(spec -> named.containsKey(spec.getColumnName()))
        .map(spec -> {
          String value = named.get(spec.getColumnName());
          // the partition of no value is named, not valued, and a transform of nothing is nothing
          return ConfVars.DEFAULT_PARTITION_NAME.defaultStrVal.equals(value) ?
              spec.toHiveExpr(conf) + " is null" :
              spec.toHiveExpr(conf) + " = " + spec.toHiveExpr(
                  genPartValueString(getColTypeOf(tbl, spec.getColumnName()), value));
        })
        .collect(Collectors.joining(" and "));
  }

  private static String getColTypeOf(Table tbl, String partKey) {
    for (FieldSchema fs : tbl.getPartCols()) {
      if (partKey.equalsIgnoreCase(fs.getName())) {
        return fs.getType().toLowerCase();
      }
    }
    throw new RuntimeException("Unknown partition key : " + partKey);
  }

  protected static List<FieldSchema> getFieldSchemasByColName(Table tbl, List<String> colNames)
      throws SemanticException {
    Map<String, FieldSchema> specifiedColsMap = new HashMap<>();
    for (String colName : colNames) {
      specifiedColsMap.put(colName.toLowerCase(), new FieldSchema(colName, null, null));
    }

    for (FieldSchema pk : tbl.getPartitionKeys()) {
      FieldSchema fs = specifiedColsMap.get(pk.getName().toLowerCase());
      if (fs != null) {
        throw new SemanticException(ErrorMsg.COLUMNSTATSCOLLECTOR_INVALID_COLUMN.getMsg()
            + " [Try removing column '" + fs.getName() + "' from column list]");
      }
    }

    List<FieldSchema> colsToLookUp = tbl.hasNonNativePartitionSupport() ? tbl.getAllCols() : tbl.getCols();
    for (FieldSchema col : colsToLookUp) {
      specifiedColsMap.computeIfPresent(col.getName().toLowerCase(), (key, value) -> col);
    }

    List<FieldSchema> result = new ArrayList<>();
    List<String> tableColNames = new FieldSchemas(colsToLookUp).getColName();
    for (String colName : colNames) {
      FieldSchema fs = specifiedColsMap.get(colName.toLowerCase());

      // If the type is null, the column does not exist as its FieldSchema was not populated from tbl.getCols()
      if (fs.getType() == null) {
        String msg = "'" + colName + "' (possible columns are " + tableColNames + ")";
        throw new SemanticException(ErrorMsg.INVALID_COLUMN.getMsg(msg));
      }

      String type = fs.getType();
      TypeInfo typeInfo = TypeInfoUtils.getTypeInfoFromTypeString(type);
      boolean isSupported = ColumnStatsAutoGatherContext.isColumnSupported(typeInfo.getCategory(), () -> typeInfo);
      if (!isSupported) {
        logTypeWarning(colName, type);
      } else {
        result.add(new FieldSchema(colName, type, fs.getComment()));
      }
    }
    return result;
  }

  private String genRewrittenQuery(FieldSchemas columnSchemas, HiveConf conf,
      List<TransformSpec> partTransformSpec, Map<String, String> partSpec, boolean isPartitionStats)
      throws SemanticException {
    String rewritten =
        genRewrittenQuery(tbl, columnSchemas, conf, partTransformSpec, partSpec, isPartitionStats, false);
    isRewritten = true;
    return rewritten;
  }

  /**
   * Generates a SQL statement that will compute the stats for all columns
   * included in the input table.
   */
  protected static String genRewrittenQuery(Table tbl, HiveConf conf,
      List<TransformSpec> partTransformSpec, Map<String, String> partSpec, boolean isPartitionStats)
      throws SemanticException {
    return ColumnStatsSemanticAnalyzer.genRewrittenQuery(tbl, getStatsEligibleFieldSchemas(tbl), conf,
        partTransformSpec, partSpec, isPartitionStats, true);
  }

  /**
   * Return the source table name to use in the temporary query that computes column statistics.
   * Keep an explicitly selected catalog when it differs from the session catalog; otherwise the
   * rewritten query would analyze the table with the same db.table name in the session catalog.
   */
  static String getRewrittenSourceTableName(Table tbl, HiveConf conf) {
    boolean includeCatalog = tbl.getCatName() != null
        && !tbl.getCatName().equalsIgnoreCase(HiveUtils.getCurrentCatalogOrDefault(conf))
        && tbl.getSnapshotRef() == null;
    return getFullTableNameForSQL(tbl.getFullTableName(), conf, includeCatalog);
  }

  private static String genRewrittenQuery(Table tbl, FieldSchemas columnSchemas, HiveConf conf,
      List<TransformSpec> partTransformSpec, Map<String, String> partSpec, boolean isPartitionStats,
      boolean useTableValues) throws SemanticException {
    StringBuilder rewrittenQueryBuilder = new StringBuilder("select ");

    StringBuilder columnNamesBuilder = new StringBuilder();
    StringBuilder columnDummyValuesBuilder = new StringBuilder();
    for (int i = 0; i < columnSchemas.size(); i++) {
      if (i > 0) {
        rewrittenQueryBuilder.append(", ");
        columnNamesBuilder.append(", ");
        columnDummyValuesBuilder.append(", ");
      }

      FieldSchema columnSchema = columnSchemas.get(i);
      final String columnName = unparseIdentifier(columnSchema.getName(), conf);
      final TypeInfo typeInfo = TypeInfoUtils.getTypeInfoFromTypeString(columnSchema.getType());
      
      genComputeStats(rewrittenQueryBuilder, conf, i, columnName, typeInfo);

      columnNamesBuilder.append(columnName);

      columnDummyValuesBuilder.append(
          "cast(null as " + typeInfo + ")");
    }

    if (isPartitionStats) {
      if (partTransformSpec != null) {
        // a write produces one spec, so its rows can be grouped by the transforms themselves,
        // and carry the values those were applied to for the table to name the group
        rewrittenQueryBuilder.append(", ").append(TransformSpec.toSourceStructExpr(partTransformSpec, conf));
      } else if (tbl.hasNonNativePartitionSupport()) {
        // group every row by its read-side partition name
        rewrittenQueryBuilder.append(", ").append(unparseIdentifier(PARTITION_NAME.getName(), conf));
      } else {
        for (FieldSchema fs : tbl.getPartCols()) {
          String identifier = unparseIdentifier(fs.getName(), conf);
          rewrittenQueryBuilder.append(", ").append(identifier);
          columnNamesBuilder.append(", ").append(identifier);

          columnDummyValuesBuilder.append(", cast(null as ")
            .append(TypeInfoUtils.getTypeInfoFromTypeString(fs.getType()).toString())
            .append(")");
        }
      }
    }

    rewrittenQueryBuilder.append(" from ");
    if (useTableValues) {
      //TABLE(VALUES(cast(null as int),cast(null as string))) AS tablename(col1,col2)
      rewrittenQueryBuilder.append("table(values(")
        // Values
        .append(columnDummyValuesBuilder)
        .append(")) as ")
        .append(unparseIdentifier(tbl.getTableName() ,conf))
        .append("(")
        // Columns
        .append(columnNamesBuilder)
        .append(")");
    } else {
      rewrittenQueryBuilder.append(getRewrittenSourceTableName(tbl, conf));
    }

    // If partition level statistics is requested, add predicate and group by as needed to rewritten
    // query
    if (isPartitionStats) {
      if (partTransformSpec != null) {
        rewrittenQueryBuilder.append("\ngroup by ").append(partTransformSpec.stream()
            .map(spec -> spec.toHiveExpr(conf)).collect(Collectors.joining(", ")));
      } else if (!tbl.hasNonNativePartitionSupport()) {
        rewrittenQueryBuilder.append(genPartitionClause(tbl, partSpec, conf));
      } else {
        // the name groups rows of every spec alike, so the scan is held to the partitions the
        // statement named by naming them too
        Map<String, String> named = namedPartitionValues(partSpec);
        if (!named.isEmpty()) {
          rewrittenQueryBuilder.append(genNamedPartitionClause(tbl, named, conf));
        }
        rewrittenQueryBuilder.append("\ngroup by ")
            .append(unparseIdentifier(PARTITION_NAME.getName(), conf));
      }
    }

    String rewrittenQuery = rewrittenQueryBuilder.toString();
    rewrittenQuery = new VariableSubstitution(
        () -> SessionState.get().getHiveVariables()).substitute(conf, rewrittenQuery);
    return rewrittenQuery;
  }

  private static void genComputeStats(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      int pos, String columnName, TypeInfo typeInfo) throws SemanticException {
    Preconditions.checkArgument(typeInfo.getCategory() == Category.PRIMITIVE);
    ColumnStatsType columnStatsType =
        ColumnStatsType.getColumnStatsType((PrimitiveTypeInfo) typeInfo);
    List<ColumnStatsField> columnStatsFields = columnStatsType.getColumnStats();
    columnStatsFields = ColumnStatsType.removeDisabledStatistics(conf, columnStatsFields);
    // The first column is always the type
    // The rest of columns will depend on the type itself
    for (int i = 0; i < columnStatsFields.size(); i++) {
      ColumnStatsField columnStatsField = columnStatsFields.get(i);
      if (i > 0) {
        rewrittenQueryBuilder.append(", ");
      }
      appendStatsField(rewrittenQueryBuilder, conf, columnStatsField, columnStatsType,
          columnName, pos);
    }
  }

  private static void appendStatsField(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      ColumnStatsField columnStatsField, ColumnStatsType columnStatsType,
      String columnName, int pos) throws SemanticException {
    switch (columnStatsField) {
    case COLUMN_STATS_TYPE:
      appendColumnType(rewrittenQueryBuilder, conf, columnStatsType, pos);
      break;
    case COUNT_TRUES:
      appendCountTrues(rewrittenQueryBuilder, conf, columnName, pos);
      break;
    case COUNT_FALSES:
      appendCountFalses(rewrittenQueryBuilder, conf, columnName, pos);
      break;
    case COUNT_NULLS:
      appendCountNulls(rewrittenQueryBuilder, conf, columnName, pos);
      break;
    case MIN:
      appendMin(rewrittenQueryBuilder, conf, columnStatsType, columnName, pos);
      break;
    case MAX:
      appendMax(rewrittenQueryBuilder, conf, columnStatsType, columnName, pos);
      break;
    case NDV:
      appendNDV(rewrittenQueryBuilder, conf, columnName, pos);
      break;
    case BITVECTOR:
      appendBitVector(rewrittenQueryBuilder, conf, columnName, pos);
      break;
    case KLL_SKETCH:
      appendKllSketch(rewrittenQueryBuilder, conf, columnName, columnStatsType, pos);
      break;
    case MAX_LENGTH:
      appendMaxLength(rewrittenQueryBuilder, conf, columnName, pos);
      break;
    case AVG_LENGTH:
      appendAvgLength(rewrittenQueryBuilder, conf, columnName, pos);
      break;
    default:
      throw new SemanticException("Not supported field " + columnStatsField);
    }
  }

  private static void appendColumnType(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      ColumnStatsType columnStatsType, int pos) {
    rewrittenQueryBuilder.append("'")
        .append(columnStatsType.toString())
        .append("' AS ")
        .append(unparseIdentifier(ColumnStatsField.COLUMN_STATS_TYPE.getFieldName() + pos, conf));
  }

  private static void appendMin(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      ColumnStatsType columnStatsType, String columnName, int pos) {
    switch (columnStatsType) {
    case LONG:
      rewrittenQueryBuilder.append("CAST(min(")
          .append(columnName)
          .append(") AS bigint) AS ");
      break;
    case DOUBLE:
      rewrittenQueryBuilder.append("CAST(min(")
          .append(columnName)
          .append(") AS double) AS ");
      break;
    default:
      rewrittenQueryBuilder.append("min(")
          .append(columnName)
          .append(") AS ");
      break;
    }
    rewrittenQueryBuilder.append(
        unparseIdentifier(ColumnStatsField.MIN.getFieldName() + pos, conf));
  }

  private static void appendMax(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      ColumnStatsType columnStatsType, String columnName, int pos) {
    switch (columnStatsType) {
    case LONG:
      rewrittenQueryBuilder.append("CAST(max(")
          .append(columnName)
          .append(") AS bigint) AS ");
      break;
    case DOUBLE:
      rewrittenQueryBuilder.append("CAST(max(")
          .append(columnName)
          .append(") AS double) AS ");
      break;
    default:
      rewrittenQueryBuilder.append("max(")
          .append(columnName)
          .append(") AS ");
      break;
    }
    rewrittenQueryBuilder.append(
        unparseIdentifier(ColumnStatsField.MAX.getFieldName() + pos, conf));
  }

  private static void appendMaxLength(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName, int pos) {
    rewrittenQueryBuilder.append("CAST(COALESCE(max(LENGTH(")
        .append(columnName)
        .append(")), 0) AS bigint) AS ")
        .append(unparseIdentifier(ColumnStatsField.MAX_LENGTH.getFieldName() + pos, conf));
  }

  private static void appendAvgLength(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName, int pos) {
    rewrittenQueryBuilder.append("CAST(COALESCE(avg(COALESCE(LENGTH(")
        .append(columnName)
        .append("), 0)), 0) AS double) AS ")
        .append(unparseIdentifier(ColumnStatsField.AVG_LENGTH.getFieldName() + pos, conf));
  }

  private static void appendCountNulls(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName, int pos) {
    rewrittenQueryBuilder.append("CAST(count(1) - count(")
        .append(columnName)
        .append(") AS bigint) AS ")
        .append(unparseIdentifier(ColumnStatsField.COUNT_NULLS.getFieldName() + pos, conf));
  }

  private static void appendNDV(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName, int pos) throws SemanticException {
    rewrittenQueryBuilder.append("COALESCE(NDV_COMPUTE_BIT_VECTOR(");
    appendBitVector(rewrittenQueryBuilder, conf, columnName);
    rewrittenQueryBuilder.append("), 0) AS ")
        .append(unparseIdentifier(ColumnStatsField.NDV.getFieldName() + pos, conf));
  }

  private static void appendBitVector(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName, int pos) throws SemanticException {
    appendBitVector(rewrittenQueryBuilder, conf, columnName);
    rewrittenQueryBuilder.append(" AS ")
        .append(unparseIdentifier(ColumnStatsField.BITVECTOR.getFieldName() + pos, conf));
  }

  private static void appendKllSketch(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName, ColumnStatsType columnStatsType, int pos) throws SemanticException {
    appendKllSketch(rewrittenQueryBuilder, conf, columnName, columnStatsType);
    rewrittenQueryBuilder.append(" AS ")
        .append(unparseIdentifier(ColumnStatsField.KLL_SKETCH.getFieldName() + pos, conf));
  }

  private static void appendBitVector(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName) throws SemanticException {
    String func = HiveConf.getVar(conf, ConfVars.HIVE_STATS_NDV_ALGO).toLowerCase();
    if ("hll".equals(func)) {
      rewrittenQueryBuilder
          .append("compute_bit_vector_hll(")
          .append(columnName)
          .append(")");
    } else if ("fm".equals(func)) {
      int numBitVectors;
      try {
        numBitVectors = HiveStatsUtils.getNumBitVectorsForNDVEstimation(conf);
      } catch (Exception e) {
        throw new SemanticException(e.getMessage());
      }
      rewrittenQueryBuilder.append("compute_bit_vector_fm(")
          .append(columnName)
          .append(", ")
          .append(numBitVectors)
          .append(")");
    } else {
      throw new UDFArgumentException("available ndv computation options are hll and fm. Got: " + func);
    }
  }

  private static void appendKllSketch(StringBuilder rewrittenQueryBuilder, HiveConf conf, String columnName,
      ColumnStatsType columnStatsType) throws SemanticException {
    int k;
    try {
      k = HiveStatsUtils.getKParamForKllSketch(conf);
    } catch (Exception e) {
      throw new SemanticException(e.getMessage());
    }

    boolean isDateFamily = columnStatsType.equals(ColumnStatsType.DATE) ||
        columnStatsType.equals(ColumnStatsType.TIMESTAMP);

    if (isDateFamily) {
      rewrittenQueryBuilder.append("ds_kll_sketch(cast(unix_timestamp(")
          .append(columnName)
          .append(") as float)");
    } else {
      // add cast to float to make sure it works for other numeric types
      rewrittenQueryBuilder.append("ds_kll_sketch(cast(")
          .append(columnName)
          .append(" as float)");
    }
    rewrittenQueryBuilder.append(", ")
        .append(k)
        .append(")");
  }

  private static void appendCountTrues(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName, int pos) {
    rewrittenQueryBuilder.append("CAST(count(CASE WHEN ")
        .append(columnName)
        .append(" IS TRUE THEN 1 ELSE null END) AS bigint) AS ")
        .append(unparseIdentifier(ColumnStatsField.COUNT_TRUES.getFieldName() + pos, conf));
  }

  private static void appendCountFalses(StringBuilder rewrittenQueryBuilder, HiveConf conf,
      String columnName, int pos) {
    rewrittenQueryBuilder.append("CAST(count(CASE WHEN ")
        .append(columnName)
        .append(" IS FALSE THEN 1 ELSE null END) AS bigint) AS ")
        .append(unparseIdentifier(ColumnStatsField.COUNT_FALSES.getFieldName() + pos, conf));
  }

  private ASTNode genRewrittenTree(String rewrittenQuery) throws SemanticException {
    // Parse the rewritten query string
    ctx = new Context(conf);
    ctx.setCmd(rewrittenQuery);
    ctx.setHDFSCleanup(true);

    try {
      return ParseUtils.parse(rewrittenQuery, ctx);
    } catch (ParseException e) {
      throw new SemanticException(ErrorMsg.COLUMNSTATSCOLLECTOR_PARSE_ERROR.getMsg());
    }
  }

  private static void logTypeWarning(String colName, String colType) {
    String warning = "Only primitive type arguments are accepted but " + colType
        + " is passed for " + colName + ".";
    warning = "WARNING: " + warning;
    CONSOLE.printInfo(warning);
  }

  @Override
  public void analyze(ASTNode ast, Context origCtx) throws SemanticException {
    QB qb;
    QBParseInfo qbp;

    // initialize QB
    init(true);
    resetJdbcCatalogWriteCheck();

    // check if it is no scan. grammar prevents coexit noscan/columns
    super.processNoScanCommand(ast);
    /* Rewrite only analyze table <> column <> compute statistics; Don't rewrite analyze table
     * command - table stats are collected by the table scan operator and is not rewritten to
     * an aggregation.
     */
    if (shouldRewrite(ast)) {
      tbl = AnalyzeCommandUtils.getTable(ast, this);
      // ANALYZE writes column statistics. JDBC catalogs are read-only even when the table is
      // named with an explicit catalog instead of being in the session catalog.
      checkCatalogWritable(tbl.getCatName());

      if (tbl.getMetaTable() != null) {
        throw new SemanticException("Cannot analyze metadata table: " + tbl.getMetaTable());
      }
      originalTree = ast;
      boolean isPartitionStats = AnalyzeCommandUtils.isPartitionLevelStats(ast) 
          || StatsUtils.isPartitionStats(tbl, conf);
      // naming partitions asks for the statistics of those alone, which a table keeping one set for
      // itself has nowhere to put
      validateUnsupportedPartitionClause(tbl,
          AnalyzeCommandUtils.isPartitionLevelStats(ast) && !StatsUtils.isPartitionStats(tbl, conf));
      
      Map<String, String> partSpec = (isPartitionStats) ?
          AnalyzeCommandUtils.getPartKeyValuePairsFromAST(tbl, ast, conf) : null;

      List<FieldSchema> columnSchemas = getColumnsFromAst(ast);

      if (isPartitionStats) {
        handlePartialPartitionSpec(partSpec, null);
      }
      rewrittenColumnSchemas = new FieldSchemas(columnSchemas);
      isTableLevel = !isPartitionStats;
      if (partSpec != null && partSpec.values().stream().anyMatch(Objects::nonNull)) {
        queryState.setAnalyzePartition(true);
      }
      rewrittenQuery = genRewrittenQuery(rewrittenColumnSchemas, conf, null, partSpec, isPartitionStats);
      rewrittenTree = genRewrittenTree(rewrittenQuery);
    } else {
      // Not an analyze table column compute statistics statement - don't do any rewrites
      originalTree = rewrittenTree = ast;
      rewrittenQuery = null;
      isRewritten = false;
    }

    // Setup the necessary metadata if originating from analyze rewrite
    if (isRewritten) {
      qb = getQB();
      qb.setAnalyzeRewrite(true);
      qbp = qb.getParseInfo();
      analyzeRewrite = new AnalyzeRewriteContext();
      analyzeRewrite.setTableName(tbl.getFullyQualifiedName());
      analyzeRewrite.setTblLvl(isTableLevel);
      analyzeRewrite.setFieldSchemas(rewrittenColumnSchemas);
      qbp.setAnalyzeRewrite(analyzeRewrite);
      origCtx.addSubContext(ctx);
      initCtx(ctx);
      ctx.setExplainConfig(origCtx.getExplainConfig());
      LOG.info("Invoking analyze on rewritten query");
      analyzeInternal(rewrittenTree);
      // After analyzeInternal() Hiveop get set as Query
      // since we are passing in AST for select query, so reset it.
      this.queryState.setCommandType(HiveOperation.ANALYZE_TABLE);
    } else {
      initCtx(origCtx);
      LOG.info("Invoking analyze on original query");
      analyzeInternal(originalTree);
    }
    rejectWriteTargetsOnJdbcCatalog();
  }

  /**
   * @param ast
   *          is the original analyze ast
   * @param context
   *          the column stats auto gather context
   * @return the rewritten AST
   */
  public ASTNode rewriteAST(ASTNode ast, ColumnStatsAutoGatherContext context)
      throws SemanticException {
    // Save away the original AST
    originalTree = ast;

    tbl = AnalyzeCommandUtils.getTable(ast, this);

    boolean isPartitionStats = AnalyzeCommandUtils.isPartitionLevelStats(ast)
        || StatsUtils.isPartitionStats(tbl, conf);
    List<TransformSpec> partTransformSpec = null;
    Map<String, String> partSpec = null;

    List<FieldSchema> columnSchemas = getColumnsFromAst(ast);

    if (isPartitionStats) {
      partSpec = AnalyzeCommandUtils.getPartKeyValuePairsFromAST(tbl, ast, conf);
      handlePartialPartitionSpec(partSpec, context);
      if (tbl.hasNonNativePartitionSupport()) {
        // a write produces one spec, so the transforms group its rows
        partTransformSpec = tbl.getStorageHandler().getPartitionTransformSpec(tbl);
      }
    }
    rewrittenColumnSchemas = new FieldSchemas(columnSchemas);
    isTableLevel = !isPartitionStats;

    rewrittenQuery = genRewrittenQuery(rewrittenColumnSchemas, conf, partTransformSpec, partSpec, isPartitionStats);
    rewrittenTree = genRewrittenTree(rewrittenQuery);

    return rewrittenTree;
  }

  protected List<FieldSchema> getColumnsFromAst(ASTNode ast) throws SemanticException {
    List<FieldSchema> statsEligibleFS = null;
    List<String> columnNames;
    if (ast.getChildCount() == 2) {
      FieldSchemas eligibleFS = getStatsEligibleFieldSchemas(tbl);
      statsEligibleFS = eligibleFS.getSchemas();
      columnNames = eligibleFS.getColName();
    } else {
      columnNames = getExplicitColumnNamesFromAst(ast);
    }

    return statsEligibleFS != null ? statsEligibleFS : getFieldSchemasByColName(tbl, columnNames);
  }

  AnalyzeRewriteContext getAnalyzeRewriteContext() {
    AnalyzeRewriteContext analyzeRewrite = new AnalyzeRewriteContext();
    analyzeRewrite.setTableName(tbl.getFullyQualifiedName());
    analyzeRewrite.setTblLvl(isTableLevel);
    analyzeRewrite.setFieldSchemas(rewrittenColumnSchemas);
    return analyzeRewrite;
  }

  static AnalyzeRewriteContext genAnalyzeRewriteContext(HiveConf conf, Table tbl) {
    AnalyzeRewriteContext analyzeRewrite = new AnalyzeRewriteContext();
    analyzeRewrite.setTableName(tbl.getFullyQualifiedName());
    analyzeRewrite.setTblLvl(!StatsUtils.isPartitionStats(tbl, conf));
    analyzeRewrite.setFieldSchemas(getStatsEligibleFieldSchemas(tbl));
    return analyzeRewrite;
  }

  @Override
  public void setQueryType(ASTNode tree) {
    queryProperties.setQueryType(QueryProperties.QueryType.STATS);
  }
}
