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

package org.apache.hadoop.hive.ql.reexec;

import com.google.common.base.Throwables;
import org.apache.hadoop.hive.ql.Driver;
import org.apache.hadoop.hive.ql.hooks.ExecuteWithHookContext;
import org.apache.hadoop.hive.ql.hooks.HookContext;
import org.apache.hadoop.hive.ql.plan.mapper.PlanMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ReExecuteOnWriteConflictPlugin implements IReExecutionPlugin {
  private static final Logger LOG = LoggerFactory.getLogger(ReExecuteOnWriteConflictPlugin.class);
  private boolean retryPossible;

  private static final String validationException = "org.apache.iceberg.exceptions.ValidationException";

  private final class LocalHook implements ExecuteWithHookContext {
    @Override
    public void run(HookContext hookContext) {
      if (hookContext.getHookType() != HookContext.HookType.ON_FAILURE_HOOK) {
        return;
      }
      Throwable exception = hookContext.getException();
      if (exception == null) {
        return;
      }
      Throwable rootCause = Throwables.getRootCause(exception);

      if (isRetryable(rootCause)) {
        LOG.info("Write conflict detected ({}), retrying query.", rootCause.getClass().getName());
        retryPossible = true;
      }
    }
  }

  private static boolean isRetryable(Throwable t) {
    return validationException.equals(t.getClass().getName());
  }

  @Override
  public void initialize(Driver driver) {
    driver.getHookRunner().addOnFailureHook(new LocalHook());
  }

  @Override
  public void beforeExecute(int executionIndex, boolean explainReOptimization) {
    retryPossible = false;
  }

  @Override
  public boolean shouldReExecute(int executionNum) {
    return retryPossible;
  }

  @Override
  public boolean shouldReExecuteAfterCompile(int executionNum, PlanMapper oldPlanMapper, PlanMapper newPlanMapper) {
    return retryPossible;
  }
}
