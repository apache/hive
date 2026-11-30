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

package org.apache.hadoop.hive.ql.exec.vector.ptf;

import java.util.List;

import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector.Type;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.expressions.VectorExpression;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.plan.ptf.WindowFrameDef;

import com.google.common.base.Preconditions;

/**
 * Evaluates lead() as a group-aggregated streaming evaluator: lead needs rows that arrive after
 * the current one, so the partition is buffered. The input values are collected in
 * {@link #onBufferGroupBatch} while buffering, and written into the output column when the batches
 * are forwarded. Row r of the partition is the lead of row r - amt, so the first amt rows are
 * never kept.
 */
public class VectorPTFEvaluatorLead extends VectorPTFEvaluatorAbstractLeadLag {

  // Larger storage is released at the end of the partition, so one big partition does not pin its
  // memory.
  private static final int MAX_RETAINED_LEAD_VALUES = 64 * VectorizedRowBatch.DEFAULT_SIZE;

  // The lead value of row r of the partition is at index r.
  private ColumnVector leadValues;
  private int leadValueCount;
  // Rows of the partition buffered so far.
  private int bufferedRows;
  // Rows of the partition forwarded so far.
  private int forwardedRows;

  public VectorPTFEvaluatorLead(WindowFrameDef windowFrameDef, VectorExpression inputVecExpr,
      int outputColumnNum, Type type, int amt, VectorExpression defaultValueExpression) {
    super(windowFrameDef, inputVecExpr, outputColumnNum, type, amt, defaultValueExpression);
    resetEvaluator();
  }

  @Override
  public boolean isGroupAggregatedStreamingEvaluator() {
    return true;
  }

  @Override
  public void addStreamingGroupResults(List<Integer> groupRowCounts) throws HiveException {
    // Lead only needs the values collected in onBufferGroupBatch.
  }

  @Override
  public void onBufferGroupBatch(VectorizedRowBatch batch) throws HiveException {
    // We do not filter when PTF is in reducer.
    Preconditions.checkState(!batch.selectedInUse);
    final int size = batch.size;
    // The first amt rows of the partition are nobody's lead.
    final int inputStart = (int) Math.min(size, Math.max(0L, (long) amt - bufferedRows));
    final int count = size - inputStart;
    if (count > 0) {
      final ColumnVector input = batch.cols[inputColumnNum];
      leadValues = ensureCapacity(leadValues, input, leadValueCount + count, Integer.MAX_VALUE);
      copyRows(input, inputStart, leadValues, leadValueCount, count);
      leadValueCount += count;
    }
    bufferedRows += size;
  }

  @Override
  public void evaluateGroupBatch(VectorizedRowBatch batch) throws HiveException {
    // We do not filter when PTF is in reducer.
    Preconditions.checkState(!batch.selectedInUse);
    final int size = batch.size;
    if (size == 0) {
      return;
    }
    final ColumnVector output = batch.cols[outputColumnNum];
    output.isRepeating = false;
    output.noNulls = true;

    // Row i of the batch is row forwardedRows + i of the partition. Rows [0, leadEnd) have a row
    // amt rows ahead, the others get the default value.
    final int leadEnd = Math.min(size, Math.max(0, leadValueCount - forwardedRows));
    copyRows(leadValues, forwardedRows, output, 0, leadEnd);
    copyRows(getDefaultValueVector(batch), leadEnd, output, leadEnd, size - leadEnd);
    forwardedRows += size;
  }

  @Override
  public void resetEvaluator() {
    leadValueCount = 0;
    bufferedRows = 0;
    forwardedRows = 0;
    if (leadValues != null && leadValues.isNull.length > MAX_RETAINED_LEAD_VALUES) {
      leadValues = null;
    }
  }
}
