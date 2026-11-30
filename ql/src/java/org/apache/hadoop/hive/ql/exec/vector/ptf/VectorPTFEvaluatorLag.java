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

import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector.Type;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.expressions.VectorExpression;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.plan.ptf.WindowFrameDef;

import com.google.common.base.Preconditions;

/**
 * Streams lag(): the output of row i of the partition is the input of row i - amt. It keeps the
 * last min(amt, rows streamed) input values of the partition in a ring, so a batch can lag into
 * earlier batches. The memory is bounded by amt rows (and by the partition size).
 */
public class VectorPTFEvaluatorLag extends VectorPTFEvaluatorAbstractLeadLag {

  // Rows of the partition already streamed.
  private long rowsSeen;
  // Row r of the partition is at slot r % amt.
  private ColumnVector history;

  public VectorPTFEvaluatorLag(WindowFrameDef windowFrameDef, VectorExpression inputVecExpr,
      int outputColumnNum, Type type, int amt, VectorExpression defaultValueExpression) {
    super(windowFrameDef, inputVecExpr, outputColumnNum, type, amt, defaultValueExpression);
    resetEvaluator();
  }

  @Override
  public void evaluateGroupBatch(VectorizedRowBatch batch) throws HiveException {
    // We do not filter when PTF is in reducer.
    Preconditions.checkState(!batch.selectedInUse);
    final int size = batch.size;
    if (size == 0) {
      return;
    }
    final ColumnVector input = batch.cols[inputColumnNum];
    final ColumnVector output = batch.cols[outputColumnNum];
    output.isRepeating = false;
    output.noNulls = true;

    // Row i of the batch is row rowsSeen + i of the partition and lags into row rowsSeen + i - amt:
    // rows [0, defaultEnd) have no such row, rows [defaultEnd, historyEnd) find it in an earlier
    // batch and rows [historyEnd, size) in this one.
    final int defaultEnd = (int) Math.min(size, Math.max(0, amt - rowsSeen));
    final int historyEnd = Math.min(size, amt);
    copyRows(getDefaultValueVector(batch), 0, output, 0, defaultEnd);
    copyFromHistory(rowsSeen + defaultEnd - amt, output, defaultEnd, historyEnd - defaultEnd);
    copyRows(input, 0, output, historyEnd, size - historyEnd);

    saveToHistory(input, size);
    rowsSeen += size;
  }

  private void copyFromHistory(long firstRow, ColumnVector output, int outputStart, int length) {
    if (length <= 0) {
      return;
    }
    final int slot = (int) (firstRow % amt);
    final int first = Math.min(length, amt - slot);
    copyRows(history, slot, output, outputStart, first);
    copyRows(history, 0, output, outputStart + first, length - first);
  }

  private void saveToHistory(ColumnVector input, int size) {
    if (amt == 0) {
      return;
    }
    // Later batches only lag into the last amt rows of the partition.
    final int count = Math.min(size, amt);
    final int inputStart = size - count;
    history = ensureCapacity(history, input, (int) Math.min(amt, rowsSeen + size), amt);
    final int slot = (int) ((rowsSeen + inputStart) % amt);
    final int first = Math.min(count, amt - slot);
    copyRows(input, inputStart, history, slot, first);
    copyRows(input, inputStart + first, history, 0, count - first);
  }

  @Override
  public void resetEvaluator() {
    // The history is kept for reuse, only the rows below rowsSeen are ever read.
    rowsSeen = 0;
  }
}
