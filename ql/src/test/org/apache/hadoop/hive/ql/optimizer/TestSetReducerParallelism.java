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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hive.ql.optimizer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.Stack;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.CompilationOpContext;
import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.exec.FileSinkOperator;
import org.apache.hadoop.hive.ql.exec.Operator;
import org.apache.hadoop.hive.ql.exec.ReduceSinkOperator;
import org.apache.hadoop.hive.ql.exec.SelectOperator;
import org.apache.hadoop.hive.ql.exec.TableScanOperator;
import org.apache.hadoop.hive.ql.metadata.HiveStorageHandler;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.parse.OptimizeTezProcContext;
import org.apache.hadoop.hive.ql.parse.ParseContext;
import org.apache.hadoop.hive.ql.plan.FileSinkDesc;
import org.apache.hadoop.hive.ql.plan.ReduceSinkDesc;
import org.apache.hadoop.hive.ql.plan.ReduceSinkDesc.ReducerTraits;
import org.apache.hadoop.hive.ql.plan.Statistics;
import org.apache.hadoop.hive.ql.plan.TableScanDesc;
import org.junit.Test;

/**
 * The reducers of the delete writers of a merge-on-read DML are sized for the existing deletes they rewrite too.
 */
public class TestSetReducerParallelism {

  private static final long MB = 1024L * 1024;
  private static final long BYTES_PER_REDUCER = 256 * MB;

  @Test
  public void testRewrittenDeletesFixTheWriterCount() throws Exception {
    ReduceSinkDesc desc = plan(Context.Operation.DELETE, false, 10L * 1024 * MB, 300 * MB);
    assertEquals(40, desc.getNumReducers());
    assertEquals(EnumSet.of(ReducerTraits.FIXED), desc.getReducerTraits());
  }

  @Test
  public void testShuffleNeedingMoreWritersKeepsAutoParallelism() throws Exception {
    ReduceSinkDesc desc = plan(Context.Operation.DELETE, false, 1024 * MB, 100L * 1024 * MB);
    assertEquals(400, desc.getNumReducers());
    assertTrue(desc.getReducerTraits().contains(ReducerTraits.AUTOPARALLEL));
    assertFalse(desc.getReducerTraits().contains(ReducerTraits.FIXED));
  }

  @Test
  public void testOtherWritesIgnoreRewrittenDeletes() throws Exception {
    assertEquals(2, plan(Context.Operation.OTHER, false, 10L * 1024 * MB, 300 * MB).getNumReducers());
    assertEquals(2, plan(Context.Operation.DELETE, true, 10L * 1024 * MB, 300 * MB).getNumReducers());
  }

  /**
   * TS (the target table) -> RS -> SEL -> FS, the storage handler reporting the given size of rewritten deletes.
   */
  private static ReduceSinkDesc plan(Context.Operation writeOperation, boolean copyOnWrite, long rewrittenBytes,
      long shuffledBytes) throws Exception {
    HiveStorageHandler handler = mock(HiveStorageHandler.class);
    when(handler.rewrittenDeleteSize(any(), anyLong())).thenReturn(rewrittenBytes);
    Table table = mock(Table.class);
    when(table.getDbName()).thenReturn("db");
    when(table.getTableName()).thenReturn("target");
    when(table.getStorageHandler()).thenReturn(handler);

    CompilationOpContext ctx = new CompilationOpContext();
    TableScanOperator scan = new TableScanOperator(ctx);
    scan.setConf(new TableScanDesc("t", table));
    scan.setStatistics(new Statistics(1_000_000_000L, 100L * 1024 * 1024 * MB, 0, 0));

    ReduceSinkDesc desc = new ReduceSinkDesc();
    desc.setNumReducers(-1);
    desc.setKeyCols(new ArrayList<>());
    desc.setPartitionCols(new ArrayList<>());
    ReduceSinkOperator sink = new ReduceSinkOperator(ctx);
    sink.setConf(desc);
    sink.setStatistics(new Statistics(1_000_000L, shuffledBytes, 0, 0));

    FileSinkDesc fileSinkDesc = new FileSinkDesc();
    fileSinkDesc.setWriteOperation(writeOperation);
    fileSinkDesc.setCopyOnWrite(copyOnWrite);
    fileSinkDesc.setTable(table);
    FileSinkOperator fileSink = new FileSinkOperator(ctx);
    fileSink.setConf(fileSinkDesc);

    connect(scan, sink);
    connect(sink, new SelectOperator(ctx));
    connect(sink.getChildOperators().get(0), fileSink);

    HiveConf conf = new HiveConf();
    conf.setLongVar(HiveConf.ConfVars.BYTES_PER_REDUCER, BYTES_PER_REDUCER);
    conf.setIntVar(HiveConf.ConfVars.MAX_REDUCERS, 1009);
    conf.setIntVar(HiveConf.ConfVars.HADOOP_NUM_REDUCERS, -1);
    new SetReducerParallelism().process(sink, new Stack<>(), new OptimizeTezProcContext(conf, new ParseContext()));
    return desc;
  }

  private static void connect(Operator<?> parent, Operator<?> child) {
    parent.getChildOperators().add(child);
    child.getParentOperators().add(parent);
  }
}
