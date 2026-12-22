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

package org.apache.iceberg.mr.hive.test.concurrent;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hive.metastore.HiveMetaHook;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.mapred.JobContext;
import org.apache.iceberg.mr.hive.HiveIcebergMetaHook;
import org.apache.iceberg.mr.hive.HiveIcebergOutputCommitter;
import org.apache.iceberg.mr.hive.HiveIcebergStorageHandler;

public class HiveIcebergStorageHandlerStub extends HiveIcebergStorageHandler {

  private static final AtomicReference<Callable<?>> PRE_ALTER_TABLE_PRE_ACTION = new AtomicReference<>();
  private static final AtomicReference<Callable<?>> PRE_ALTER_TABLE_POST_ACTION = new AtomicReference<>();

  /**
   * Runs the action once, in the next alter_table call, after the caller read the table and before the meta hook.
   */
  public static void setPreAlterTablePreAction(Callable<?> action) {
    PRE_ALTER_TABLE_PRE_ACTION.set(action);
  }

  /**
   * Runs the action once, in the next alter_table call, between the meta hook and the HMS call.
   */
  public static void setPreAlterTablePostAction(Callable<?> action) {
    PRE_ALTER_TABLE_POST_ACTION.set(action);
  }

  private static void runOnce(AtomicReference<Callable<?>> actionRef) {
    Callable<?> action = actionRef.getAndSet(null);
    if (action != null) {
      try {
        action.call();
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Override
  public HiveMetaHook getMetaHook() {
    HiveMetaHook metaHook = super.getMetaHook();
    if (!(metaHook instanceof HiveIcebergMetaHook)) {
      return metaHook;
    }
    return new HiveIcebergMetaHook(conf) {

      @Override
      public void preAlterTable(Table hmsTable, EnvironmentContext context) throws MetaException {
        runOnce(PRE_ALTER_TABLE_PRE_ACTION);
        super.preAlterTable(hmsTable, context);
        runOnce(PRE_ALTER_TABLE_POST_ACTION);
      }
    };
  }

  @Override
  public HiveIcebergOutputCommitter getOutputCommitter() {

    return new HiveIcebergOutputCommitter() {

      @Override
      public void commitJobs(List<JobContext> contexts, Context.Operation operation) throws IOException {
        PhaserCommitDecorator.execute(
            () -> super.commitJobs(contexts, operation));
      }
    };
  }

  @Override
  public void validateCurrentSnapshot(TableDesc tableDesc) {
    super.validateCurrentSnapshot(tableDesc);
    // Notify the phaser that the snapshot validation has completed, allowing waiting threads to proceed
    PhaserCommitDecorator.onSnapshotValidated();
  }
}
