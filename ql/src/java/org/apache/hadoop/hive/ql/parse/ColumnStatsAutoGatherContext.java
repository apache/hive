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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.exec.ColumnInfo;
import org.apache.hadoop.hive.ql.exec.Operator;
import org.apache.hadoop.hive.ql.exec.RowSchema;
import org.apache.hadoop.hive.ql.exec.SelectOperator;
import org.apache.hadoop.hive.ql.exec.UDTFOperator;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.parse.BaseSemanticAnalyzer.AnalyzeRewriteContext;
import org.apache.hadoop.hive.ql.parse.type.ExprNodeTypeCheck;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeColumnDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeConstantDesc;
import org.apache.hadoop.hive.ql.plan.LoadFileDesc;
import org.apache.hadoop.hive.ql.plan.OperatorDesc;
import org.apache.hadoop.hive.ql.plan.SelectDesc;
import org.apache.hadoop.hive.ql.stats.StatsUtils;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;

/**
 * ColumnStatsAutoGatherContext: This is passed to the compiler when set
 * hive.stats.autogather=true during the INSERT, INSERT OVERWRITE, or CTAS
 * commands.
 */
public class ColumnStatsAutoGatherContext {

  public AnalyzeRewriteContext analyzeRewrite;
  private final List<LoadFileDesc> loadFileWork = new ArrayList<>();
  private final SemanticAnalyzer sa;
  private final HiveConf conf;
  private final Operator<? extends OperatorDesc> op;
  private final List<FieldSchema> columns;
  private final List<FieldSchema> partitionColumns;
  private boolean isInsertInto;
  private Table tbl;
  private Map<String, String> partSpec;
  private Context origCtx;

  private boolean isTableLevel = true;
  
  public ColumnStatsAutoGatherContext(SemanticAnalyzer sa, HiveConf conf,
      Operator<? extends OperatorDesc> op, Table tbl, Map<String, String> partSpec,
      boolean isInsertInto, Context ctx) throws SemanticException {
    super();
    this.sa = sa;
    this.conf = conf;
    this.op = op;
    this.tbl = tbl;
    this.partSpec = partSpec;
    this.isInsertInto = isInsertInto;
    this.origCtx = ctx;
    columns = tbl.getCols();
    partitionColumns = tbl.getPartCols();
  }

  public List<LoadFileDesc> getLoadFileWork() {
    return loadFileWork;
  }

  public AnalyzeRewriteContext getAnalyzeRewrite() {
    return analyzeRewrite;
  }

  public void setAnalyzeRewrite(AnalyzeRewriteContext analyzeRewrite) {
    this.analyzeRewrite = analyzeRewrite;
  }

  /**
   * Generate the statement of analyze table [tablename] compute statistics for columns
   * In non-partitioned table case, it will generate TS-SEL-GBY-RS-GBY-SEL-FS operator
   * In static-partitioned table case, it will generate TS-FIL(partitionKey)-SEL-GBY(partitionKey)-RS-GBY-SEL-FS operator
   * In dynamic-partitioned table case, it will generate TS-SEL-GBY(partitionKey)-RS-GBY-SEL-FS operator
   * However, we do not need to specify the partition-spec because (1) the data is going to be inserted to that specific partition
   * (2) we can compose the static/dynamic partition using a select operator in replaceSelectOperatorProcess.
   */
  public void insertAnalyzePipeline() throws SemanticException {
    // Keep the destination catalog when it differs from the session catalog; otherwise the
    // generated ANALYZE would resolve a same-named table in the wrong catalog.
    String analyzeCommand = "analyze table " + ColumnStatsSemanticAnalyzer.getRewrittenSourceTableName(tbl, conf)
        + " compute statistics for columns ";
    insertAnalyzePipeline(analyzeCommand, false);
  }

  /**
   * Generate the statement of SELECT compute_stats(col1) compute_stats(col2),...,
   * similar to the one generated from ANALYZE TABLE t1 COMPUTE STATISTICS FOR COLUMNS,
   * but t1 is replaced by a TABLE(VALUES(cast(null as int),cast(null as string))) AS t1(col1,col2).
   *
   * We use TABLE-VALUES statement for computing stats for CTAS statement because in those cases
   * the table has not been created yet. Once the plan for the SELECT statement is generated,
   * we connect it to the existing CTAS plan as we do for INSERT or INSERT OVERWRITE.
   */
  public void insertTableValuesAnalyzePipeline() throws SemanticException {
    // Instead of starting from analyze statement, we just generate the Select plan
    // the table is not created yet, so only the CREATE statement says how it partitions its rows
    List<TransformSpec> partTransformSpec = tbl.hasNonNativePartitionSupport() ?
        TransformSpec.fromQueryState(conf) : null;

    boolean isPartitionStats = partTransformSpec != null ?
        StatsUtils.isPartitionStatsEnabled(tbl, conf) : StatsUtils.isPartitionStats(tbl, conf);

    if (isPartitionStats && partTransformSpec == null) {
      partSpec = new HashMap<>();
      List<String> partKeys = Utilities.getColumnNamesFromFieldSchema(tbl.getPartitionKeys());
      partKeys.forEach(k -> partSpec.put(k, null));
    }
    isTableLevel = !isPartitionStats;

    String command = ColumnStatsSemanticAnalyzer.genRewrittenQuery(tbl, conf,
        partTransformSpec, partSpec, isPartitionStats);
    insertAnalyzePipeline(command, true);
  }

  private void insertAnalyzePipeline(String command, boolean rewritten) throws SemanticException {
    // 1. Based on the statement, generate the selectOperator
    Operator<?> selOp = null;
    try {
      selOp = genSelOp(command, rewritten, origCtx);
    } catch (ParseException e) {
      throw new SemanticException(e);
    }

    // 2. attach this SEL to the operator right before FS
    op.getChildOperators().add(selOp);
    selOp.getParentOperators().clear();
    selOp.getParentOperators().add(op);

    // 3. address the colExp, colList, etc for the SEL
    try {
      replaceSelectOperatorProcess((SelectOperator)selOp, op);
    } catch (HiveException e) {
      throw new SemanticException(e);
    }
  }

  private Operator genSelOp(String command, boolean rewritten, Context origCtx)
      throws ParseException, SemanticException {
    // 1. initialization
    Context ctx = new Context(conf);
    origCtx.addSubContext(ctx);
    ctx.setOpContext(origCtx.getOpContext());
    ctx.setExplainConfig(origCtx.getExplainConfig());

    // 2. parse tree and create semantic analyzer. if we need to rewrite the analyze
    // statement, we do it now
    final ASTNode ast;
    final SemanticAnalyzer sem;
    final QueryState queryState = new QueryState.Builder().withHiveConf(conf).build();
    if (rewritten) {
      // Create the context object that is needed to store the column stats
      this.analyzeRewrite = ColumnStatsSemanticAnalyzer.genAnalyzeRewriteContext(conf, tbl);
      // a table the CREATE has yet to make cannot be asked how it partitions its rows, so the
      // scope the statement was written for is the one that holds
      this.analyzeRewrite.setTblLvl(isTableLevel);

      // The analyze statement has already been rewritten, we just need to create the AST
      // and the corresponding semantic analyzer
      ast = ParseUtils.parse(command, ctx);
      BaseSemanticAnalyzer baseSem = SemanticAnalyzerFactory.get(queryState, ast);
      sem = (SemanticAnalyzer) baseSem;
    } else {
      // We need to rewrite the analyze command and get the rewritten AST
      ASTNode analyzeTree = ParseUtils.parse(command, ctx);
      BaseSemanticAnalyzer baseSem = SemanticAnalyzerFactory.get(queryState, analyzeTree);
      ColumnStatsSemanticAnalyzer colSem = (ColumnStatsSemanticAnalyzer) baseSem;
      ast = colSem.rewriteAST(analyzeTree, this);

      // Obtain the context object that is needed to store the column stats
      this.analyzeRewrite = colSem.getAnalyzeRewriteContext();

      // Analyze the rewritten statement
      baseSem = SemanticAnalyzerFactory.get(queryState, ast);
      sem = (SemanticAnalyzer) baseSem;
    }
    QB qb = new QB(null, null, false);
    ASTNode child = ast;
    ParseContext subPCtx = sem.getParseContext();
    subPCtx.setContext(ctx);
    sem.initParseCtx(subPCtx);
    sem.doPhase1(child, qb, sem.initPhase1Ctx(), null);
    // This will trigger new calls to metastore to collect metadata
    // TODO: cache the information from the metastore
    sem.getMetaData(qb);
    sem.genPlan(qb);

    // 3. populate the load file work so that ColumnStatsTask can work
    loadFileWork.addAll(sem.getLoadFileWork());

    // 4. because there is only one TS for analyze statement, we can get it.
    if (sem.topOps.values().size() != 1) {
      throw new SemanticException(
          "ColumnStatsAutoGatherContext is expecting exactly one TS, but finds "
              + sem.topOps.values().size());
    }
    Operator<?> operator = sem.topOps.values().iterator().next();

    // 5. if this has been rewritten, get the SEL after UDTF;
    // otherwise, get the first SEL after TS
    if (rewritten) {
      while (!(operator instanceof UDTFOperator)) {
        operator = operator.getChildOperators().get(0);
      }
      operator = operator.getChildOperators().get(0);
    } else {
      while (!(operator instanceof SelectOperator)) {
        operator = operator.getChildOperators().get(0);
      }
    }
    return operator;
  }

  /**
   * @param operator : the select operator in the analyze statement
   * @param input : the operator right before FS in the insert overwrite statement
   * @throws HiveException 
   */
  private void replaceSelectOperatorProcess(SelectOperator operator, Operator<? extends OperatorDesc> input)
      throws HiveException {
    RowSchema selRS = operator.getSchema();
    List<ColumnInfo> signature = new ArrayList<>();
    OpParseContext inputCtx = sa.opParseCtx.get(input);
    RowResolver inputRR = inputCtx.getRowResolver();
    List<ColumnInfo> columns = inputRR.getColumnInfos();
    List<ExprNodeDesc> colList = new ArrayList<ExprNodeDesc>();
    List<String> columnNames = new ArrayList<String>();
    Map<String, ExprNodeDesc> columnExprMap =
        new HashMap<String, ExprNodeDesc>();
    // the column positions in the operator should be like this
    // <----non-partition columns---->|<--static partition columns-->|<--dynamic partition columns-->
    //        ExprNodeColumnDesc      |      ExprNodeConstantDesc    |     ExprNodeColumnDesc
    //           from input           |         generate itself      |        from input
    //                                |

    // 1. deal with non-partition columns
    Map<String, Integer> columnNameToIndex = new HashMap<>();
    List<ColumnInfo> selRSSig = selRS.getSignature();
    for (int i = 0; i < selRSSig.size(); i++) {
      columnNameToIndex.putIfAbsent(selRSSig.get(i).getAlias(), i);
    }
    for (FieldSchema column : this.columns) {
      int index = tbl.getColumnIndexByName(column.getName());
      ColumnInfo col = columns.get(index);
      Integer selRSIdx = getSelRSColumnIndex(column.getName(), col, columnNameToIndex);
      if (selRSIdx == null) {
        continue;
      }
      ExprNodeDesc exprNodeDesc = new ExprNodeColumnDesc(col);
      colList.add(exprNodeDesc);
      String internalName = selRS.getColumnNames().get(selRSIdx);
      columnNames.add(internalName);
      columnExprMap.put(internalName, exprNodeDesc);
      signature.add(selRSSig.get(selRSIdx));
    }
    int dynPartsCount = 0;
    if (partSpec != null) {
      for (Map.Entry<String, String> entry : partSpec.entrySet()) {
        if (entry.getValue() == null) {
          dynPartsCount++;
        }
      }
    }
    // True when the input row already carries the static partition columns as real columns (e.g. Iceberg),
    // i.e. it has more columns than just the data columns plus the dynamic partition columns.
    boolean inputRRHasStaticParts = (this.columns.size() + dynPartsCount < columns.size());
    // Column layout produced for the stats-gathering select:
    //   <-- non-partition cols -->|<-- static partition cols -->|<-- dynamic partition cols -->
    // For non-native tables (e.g. Iceberg) partition columns are ordinary interleaved columns instead.
    boolean dynamicPartSeen = false;
    // Count of native static partition columns already emitted as constants. They are absent from the input
    // row, so each one shifts the input position of the columns that follow it.
    int staticPartShift = 0;
    for (int i = 0; i < partitionColumns.size(); i++) {
      String partColName = partitionColumns.get(i).getName();
      int tableIndex = tbl.getColumnIndexByName(partColName);
      boolean isStaticPartition = partSpec != null && partSpec.get(partColName) != null;

      ExprNodeDesc exprNodeDesc;
      // 2. deal with static partition columns
      if (isStaticPartition) {
        if (inputRRHasStaticParts) {
          // non-native (e.g. Iceberg): the partition column is a real column in the input row
          exprNodeDesc = new ExprNodeColumnDesc(columns.get(tableIndex - staticPartShift));
        } else {
          if (dynamicPartSeen) {
            throw new SemanticException(
                "Dynamic partition columns should not come before static partition columns.");
          }
          // native: the static partition value is a constant, not present in the input row
          exprNodeDesc = new ExprNodeConstantDesc(partSpec.get(partColName));
          staticPartShift++;
        }
      }
      // 3. dynamic partition columns: always read from the input row
      else {
        dynamicPartSeen = true;
        exprNodeDesc = new ExprNodeColumnDesc(columns.get(tableIndex - staticPartShift));
      }
      TypeInfo srcType = exprNodeDesc.getTypeInfo();

      // For non-native tables partition columns are interleaved, so find the select-RS position by name;
      // for native tables it equals the table column index.
      int selRSIndex = inputRRHasStaticParts ? columnNameToIndex.get(partColName) : tableIndex;
      TypeInfo destType = selRSSig.get(selRSIndex).getType();
      if (!srcType.equals(destType)) {
        // This may be possible when srcType is string but destType is integer
        exprNodeDesc = ExprNodeTypeCheck.getExprNodeDefaultExprProcessor()
            .createConversionCast(exprNodeDesc, (PrimitiveTypeInfo) destType);
      }
      colList.add(exprNodeDesc);
      String internalName = selRS.getColumnNames().get(selRSIndex);
      columnNames.add(internalName);
      columnExprMap.put(internalName, exprNodeDesc);
      signature.add(selRSSig.get(selRSIndex));
    }
    operator.setConf(new SelectDesc(colList, columnNames));
    operator.setColumnExprMap(columnExprMap);
    selRS.setSignature(signature);
    operator.setSchema(selRS);
  }

  private Integer getSelRSColumnIndex(String columnName, ColumnInfo col, Map<String, Integer> columnNameToIndex) {
    ObjectInspector objectInspector = col.getObjectInspector();
    if (objectInspector == null) {
      return null;
    }
    boolean columnSupported = isColumnSupported(objectInspector.getCategory(), col::getType);
    if (!columnSupported) {
      return null;
    }
    return columnNameToIndex.get(columnName);
  }

  public String getCompleteName() {
    return tbl.getFullyQualifiedName();
  }

  public boolean isInsertInto() {
    return isInsertInto;
  }

  public static boolean isColumnSupported(ObjectInspector.Category category, Supplier<TypeInfo> typeInfoSupplier) {
    if (category != ObjectInspector.Category.PRIMITIVE) {
      return false;
    }
    TypeInfo t = typeInfoSupplier.get();
    switch (((PrimitiveTypeInfo) t).getPrimitiveCategory()) {
    case BOOLEAN:
    case BYTE:
    case SHORT:
    case INT:
    case LONG:
    case TIMESTAMP:
    case FLOAT:
    case DOUBLE:
    case STRING:
    case CHAR:
    case VARCHAR:
    case BINARY:
    case DECIMAL:
    case DATE:
      return true;
    default:
      return false;
    }
  }

  public static boolean canRunAutogatherStats(Table destinationTable, Operator<? extends OperatorDesc> curr) {
    if (destinationTable.isNonNative() && destinationTable.getStorageHandler().supportsPartitioning()) {
      // On partitioned tables, the partition key is needed to store the stats.
      // However, external tables (e.g. stored by iceberg) may not define partition keys,
      // i.e., org.apache.hadoop.hive.ql.metadata.Table.getPartitionKeys() returns null.
      // So keep the same behavior as before HIVE-29432, and only run stats autogather if all columns are supported.
      return areAllColumnsSupported(curr);
    }
    return isAnyColumnSupported(curr);
  }

  private static boolean areAllColumnsSupported(Operator<? extends OperatorDesc> curr) {
    // check the ObjectInspector
    for (ColumnInfo cinfo : curr.getSchema().getSignature()) {
      if (cinfo.getIsVirtualCol() || !isColumnSupported(cinfo.getObjectInspector().getCategory(), cinfo::getType)) {
        return false;
      }
    }
    return true;
  }

  private static boolean isAnyColumnSupported(Operator<? extends OperatorDesc> curr) {
    // check the ObjectInspector
    for (ColumnInfo cinfo : curr.getSchema().getSignature()) {
      if (!cinfo.getIsVirtualCol() && isColumnSupported(cinfo.getObjectInspector().getCategory(), cinfo::getType)) {
        return true;
      }
    }
    return false;
  }

}
