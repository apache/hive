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

package org.apache.hadoop.hive.ql.optimizer;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.exec.ColumnInfo;
import org.apache.hadoop.hive.ql.exec.FileSinkOperator;
import org.apache.hadoop.hive.ql.exec.MapJoinOperator;
import org.apache.hadoop.hive.ql.exec.Operator;
import org.apache.hadoop.hive.ql.exec.OperatorFactory;
import org.apache.hadoop.hive.ql.exec.OperatorUtils;
import org.apache.hadoop.hive.ql.exec.ReduceSinkOperator;
import org.apache.hadoop.hive.ql.exec.RowSchema;
import org.apache.hadoop.hive.ql.exec.SelectOperator;
import org.apache.hadoop.hive.ql.exec.TableScanOperator;
import org.apache.hadoop.hive.ql.metadata.HiveStorageHandler;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.parse.ParseContext;
import org.apache.hadoop.hive.ql.parse.SemanticException;
import org.apache.hadoop.hive.ql.plan.ExprNodeColumnDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.FileSinkDesc;
import org.apache.hadoop.hive.ql.plan.OperatorDesc;
import org.apache.hadoop.hive.ql.plan.SelectDesc;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The records a DML deletes reach their writers through the table's distribution
 * ({@link HiveStorageHandler#acidDistributeColumns}). When it only groups them into fewer delete files
 * ({@link HiveStorageHandler#isAcidDistributionOptional}) and the records come, in the same task, from a scan of the
 * table (a DELETE, or a MERGE that broadcasts its source), the scan's tasks write them: a task holds the records of a
 * few data files, so the shuffle costs more than the delete files it saves. Records that crossed a shuffle (a shuffle
 * join) or come from a scan of another table (a MERGE that broadcasts the target) are spread over every task, and keep
 * the distribution. Runs after the join algorithms are chosen.
 */
public class ScanTaskDeleteWriters extends Transform {

  private static final Logger LOG = LoggerFactory.getLogger(ScanTaskDeleteWriters.class);

  @Override
  public ParseContext transform(ParseContext pctx) throws SemanticException {
    List<Operator<?>> scans = new ArrayList<>(pctx.getTopOps().values());
    for (FileSinkOperator fileSink : OperatorUtils.findOperators(scans, FileSinkOperator.class)) {
      ReduceSinkOperator distribution = optionalDeleteDistribution(fileSink);
      Table table = fileSink.getConf().getTable();
      if (distribution != null && fromScanOf(singleParent(distribution), table)) {
        LOG.info("The scan tasks of {} write the records it deletes: {} removed", table.getFullyQualifiedName(),
            distribution);
        remove(distribution);
      }
    }
    return pctx;
  }

  // the ReduceSink of the rewrite's DISTRIBUTE BY (no sort keys) in front of a merge-on-read delete sink
  private static ReduceSinkOperator optionalDeleteDistribution(FileSinkOperator fileSink) {
    FileSinkDesc desc = fileSink.getConf();
    Table table = desc.getTable();
    if (desc.getWriteOperation() != Context.Operation.DELETE || desc.isCopyOnWrite() || table == null ||
        table.getStorageHandler() == null || !table.getStorageHandler().isAcidDistributionOptional(table)) {
      return null;
    }
    Operator<?> op = singleParent(fileSink);
    if (op instanceof SelectOperator) {
      op = singleParent(op);
    }
    return op instanceof ReduceSinkOperator rs && rs.getConf().getKeyCols().isEmpty() &&
        !rs.getConf().getPartitionCols().isEmpty() && singleParent(rs) != null &&
        rs.getSchema().getSignature().stream().allMatch(c -> rs.getColumnExprMap().containsKey(c.getInternalName())) ?
        rs : null;
  }

  private static Operator<? extends OperatorDesc> singleParent(Operator<?> op) {
    List<Operator<? extends OperatorDesc>> parents = op.getParentOperators();
    return parents != null && parents.size() == 1 ? parents.get(0) : null;
  }

  // whether every record of op comes, in op's task, from a scan of the table: a map join passes its big table's
  private static boolean fromScanOf(Operator<?> op, Table table) {
    if (op instanceof TableScanOperator scan) {
      Table scanned = scan.getConf().getTableMetadata();
      return scanned != null && scanned.getFullyQualifiedName().equals(table.getFullyQualifiedName());
    }
    if (op == null || op instanceof ReduceSinkOperator) {
      return false;
    }
    List<Operator<? extends OperatorDesc>> parents = op instanceof MapJoinOperator mapJoin ?
        List.of(op.getParentOperators().get(mapJoin.getConf().getPosBigTable())) : op.getParentOperators();
    return parents != null && !parents.isEmpty() && parents.stream().allMatch(parent -> fromScanOf(parent, table));
  }

  // the Select after the ReduceSink goes too when it only gives the ReduceSink's input its names back
  private static void remove(ReduceSinkOperator rs) {
    Operator<? extends OperatorDesc> parent = singleParent(rs);
    if (rs.getChildOperators().size() == 1 && rs.getChildOperators().get(0) instanceof SelectOperator select &&
        passesThrough(select, rs, parent)) {
      Operator<? extends OperatorDesc> sink = select.getChildOperators().get(0);
      parent.replaceChild(rs, sink);
      sink.replaceParent(select, parent);
      select.setParentOperators(null);
      select.setChildOperators(null);
      rs.setParentOperators(null);
      rs.setChildOperators(null);
    } else {
      replaceWithSelect(rs);
    }
  }

  // whether the Select outputs the columns of the ReduceSink's input, in their order and under their names
  private static boolean passesThrough(SelectOperator select, ReduceSinkOperator rs, Operator<?> parent) {
    List<ColumnInfo> columns = parent.getSchema().getSignature();
    List<String> names = select.getConf().getOutputColumnNames();
    List<ExprNodeDesc> exprs = select.getConf().getColList();
    return select.getChildOperators().size() == 1 && names.size() == columns.size() && exprs.size() == columns.size() &&
        IntStream.range(0, columns.size()).allMatch(i -> exprs.get(i) instanceof ExprNodeColumnDesc value &&
            rs.getColumnExprMap().get(value.getColumn()) instanceof ExprNodeColumnDesc column &&
            column.getColumn().equals(columns.get(i).getInternalName()) &&
            names.get(i).equals(columns.get(i).getInternalName()));
  }

  // a Select in the ReduceSink's place computes its output columns from its input
  private static void replaceWithSelect(ReduceSinkOperator rs) {
    List<String> names = new ArrayList<>();
    List<ExprNodeDesc> exprs = new ArrayList<>();
    for (ColumnInfo column : rs.getSchema().getSignature()) {
      names.add(column.getInternalName());
      exprs.add(rs.getColumnExprMap().get(column.getInternalName()));
    }
    SelectOperator select =
        (SelectOperator) OperatorFactory.get(rs.getCompilationOpContext(), new SelectDesc(exprs, names));
    select.setSchema(new RowSchema(rs.getSchema()));
    select.setColumnExprMap(rs.getColumnExprMap());
    select.setStatistics(rs.getStatistics());

    Operator<? extends OperatorDesc> parent = singleParent(rs);
    parent.replaceChild(rs, select);
    select.setParentOperators(new ArrayList<>(List.of(parent)));
    select.setChildOperators(rs.getChildOperators());
    for (Operator<? extends OperatorDesc> child : rs.getChildOperators()) {
      child.replaceParent(rs, select);
    }
    rs.setParentOperators(null);
    rs.setChildOperators(null);
  }
}
