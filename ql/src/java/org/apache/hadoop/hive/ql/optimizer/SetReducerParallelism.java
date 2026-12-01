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

import java.util.Collection;
import java.util.EnumSet;
import java.util.Stack;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.exec.FileSinkOperator;
import org.apache.hadoop.hive.ql.exec.Operator;
import org.apache.hadoop.hive.ql.exec.OperatorUtils;
import org.apache.hadoop.hive.ql.exec.ReduceSinkOperator;
import org.apache.hadoop.hive.ql.exec.TableScanOperator;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.lib.Node;
import org.apache.hadoop.hive.ql.lib.SemanticNodeProcessor;
import org.apache.hadoop.hive.ql.lib.NodeProcessorCtx;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.parse.OptimizeTezProcContext;
import org.apache.hadoop.hive.ql.parse.SemanticException;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc.ExprNodeDescEqualityWrapper;
import org.apache.hadoop.hive.ql.plan.FileSinkDesc;
import org.apache.hadoop.hive.ql.plan.OperatorDesc;
import org.apache.hadoop.hive.ql.plan.ReduceSinkDesc;
import org.apache.hadoop.hive.ql.stats.StatsUtils;

import static org.apache.hadoop.hive.ql.plan.ReduceSinkDesc.ReducerTraits.AUTOPARALLEL;
import static org.apache.hadoop.hive.ql.plan.ReduceSinkDesc.ReducerTraits.UNIFORM;
import static org.apache.hadoop.hive.ql.plan.ReduceSinkDesc.ReducerTraits.FIXED;

/**
 * SetReducerParallelism determines how many reducers should
 * be run for a given reduce sink.
 */
public class SetReducerParallelism implements SemanticNodeProcessor {

  private static final Logger LOG = LoggerFactory.getLogger(SetReducerParallelism.class.getName());

  @SuppressWarnings("unchecked")
  @Override
  public Object process(Node nd, Stack<Node> stack,
                        NodeProcessorCtx procContext, Object... nodeOutputs)
      throws SemanticException {

    OptimizeTezProcContext context = (OptimizeTezProcContext) procContext;

    ReduceSinkOperator sink = (ReduceSinkOperator) nd;
    ReduceSinkDesc desc = sink.getConf();

    long bytesPerReducer = context.conf.getLongVar(HiveConf.ConfVars.BYTES_PER_REDUCER);
    int maxReducers = context.conf.getIntVar(HiveConf.ConfVars.MAX_REDUCERS);
    int constantReducers = context.conf.getIntVar(HiveConf.ConfVars.HADOOP_NUM_REDUCERS);

    if (context.visitedReduceSinks.contains(sink)) {
      // skip walking the children
      LOG.debug("Already processed reduce sink: " + sink.getName());
      return true;
    }

    context.visitedReduceSinks.add(sink);

    if (desc.getNumReducers() <= 0) {
      if (constantReducers > 0) {
        LOG.info("Parallelism for reduce sink "+sink+" set by user to "+constantReducers);
        desc.setNumReducers(constantReducers);
      } else {
        long numberOfBytes = 0;

        // we need to add up all the estimates from the siblings of this reduce sink
        for (Operator<? extends OperatorDesc> sibling:
          sink.getChildOperators().get(0).getParentOperators()) {
          if (sibling.getStatistics() != null) {
            numberOfBytes = StatsUtils.safeAdd(
                numberOfBytes, sibling.getStatistics().getDataSize());
          } else {
            LOG.warn("No stats available from: "+sibling);
          }
        }

        int numReducers = Utilities.estimateReducers(numberOfBytes, bytesPerReducer,
            maxReducers, false);
        // the delete writers of a merge-on-read DML also rewrite the existing deletes of the files they touch: when that
        // needs more writers than the shuffled records, the count is fixed, as Tez would shrink it by shuffled bytes
        long rewrittenBytes = rewrittenDeleteSize(sink);
        int rewriteReducers = rewrittenBytes > 0 ?
            Utilities.estimateReducers(rewrittenBytes, bytesPerReducer, maxReducers, false) : 0;
        if (rewriteReducers > numReducers) {
          LOG.info("Set parallelism for reduce sink {} to: {} for {} bytes of rewritten deletes", sink, rewriteReducers,
              rewrittenBytes);
          desc.setNumReducers(rewriteReducers);
          desc.setReducerTraits(EnumSet.of(FIXED));
          return false;
        }
        LOG.info("Set parallelism for reduce sink "+sink+" to: "+numReducers);
        desc.setNumReducers(numReducers);

        final Collection<ExprNodeDescEqualityWrapper> keyCols = ExprNodeDescEqualityWrapper.transform(desc.getKeyCols());
        final Collection<ExprNodeDescEqualityWrapper> partCols = ExprNodeDescEqualityWrapper.transform(desc.getPartitionCols());
        if (keyCols != null && keyCols.equals(partCols)) {
          desc.setReducerTraits(EnumSet.of(UNIFORM, AUTOPARALLEL));
        } else {
          desc.setReducerTraits(EnumSet.of(AUTOPARALLEL));
        }
      }
    } else {
      LOG.info("Number of reducers determined to be: "+desc.getNumReducers());
      desc.setReducerTraits(EnumSet.of(FIXED)); // usually controlled by bucketing
    }

    return false;
  }

  /**
   * The size of the existing deletes rewritten by the merge-on-read delete writers the sink feeds, for the rows of the
   * target table the statement scans; 0 for any other sink.
   */
  private static long rewrittenDeleteSize(ReduceSinkOperator sink) {
    Operator<?> op = sink;
    while (!(op instanceof FileSinkOperator) && op.getChildOperators().size() == 1) {
      op = op.getChildOperators().get(0);
    }
    if (!(op instanceof FileSinkOperator fileSink)) {
      return 0;
    }
    FileSinkDesc fileSinkDesc = fileSink.getConf();
    Table table = fileSinkDesc.getTable();
    if (fileSinkDesc.getWriteOperation() != Context.Operation.DELETE || fileSinkDesc.isCopyOnWrite() ||
        table == null || table.getStorageHandler() == null) {
      return 0;
    }
    long scannedRows = 0;
    for (TableScanOperator scan : OperatorUtils.findOperatorsUpstream(sink, TableScanOperator.class)) {
      Table scanned = scan.getConf().getTableMetadata();
      if (scanned != null && scan.getStatistics() != null &&
          scanned.getDbName().equalsIgnoreCase(table.getDbName()) &&
          scanned.getTableName().equalsIgnoreCase(table.getTableName())) {
        scannedRows = StatsUtils.safeAdd(scannedRows, scan.getStatistics().getNumRows());
      }
    }
    return scannedRows > 0 ? table.getStorageHandler().rewrittenDeleteSize(table, scannedRows) : 0;
  }
}
