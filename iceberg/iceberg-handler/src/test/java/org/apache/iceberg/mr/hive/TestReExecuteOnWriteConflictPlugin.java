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

package org.apache.iceberg.mr.hive;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.Driver;
import org.apache.hadoop.hive.ql.HookRunner;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.hooks.ExecuteWithHookContext;
import org.apache.hadoop.hive.ql.hooks.HookContext;
import org.apache.hadoop.hive.ql.reexec.ReExecuteOnWriteConflictPlugin;
import org.apache.iceberg.exceptions.ValidationException;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

public class TestReExecuteOnWriteConflictPlugin {

  @Test
  public void testRetryOnValidationException() throws Exception {
    ReExecuteOnWriteConflictPlugin plugin = new ReExecuteOnWriteConflictPlugin();
    ExecuteWithHookContext hook = initialize(plugin);

    plugin.beforeExecute(1, false);
    hook.run(failure(new RuntimeException(new ValidationException("conflict"))));
    Assert.assertTrue(plugin.shouldReExecute(1));
  }

  @Test
  public void testNoRetryOnOtherException() throws Exception {
    ReExecuteOnWriteConflictPlugin plugin = new ReExecuteOnWriteConflictPlugin();
    ExecuteWithHookContext hook = initialize(plugin);

    plugin.beforeExecute(1, false);
    hook.run(failure(new RuntimeException("other")));
    Assert.assertFalse(plugin.shouldReExecute(1));
  }

  @Test
  public void testRetryDecisionDoesNotLeak() throws Exception {
    ReExecuteOnWriteConflictPlugin plugin = new ReExecuteOnWriteConflictPlugin();
    ExecuteWithHookContext hook = initialize(plugin);
    ReExecuteOnWriteConflictPlugin otherPlugin = new ReExecuteOnWriteConflictPlugin();
    initialize(otherPlugin);

    plugin.beforeExecute(1, false);
    hook.run(failure(new ValidationException("conflict")));
    Assert.assertTrue(plugin.shouldReExecute(1));
    Assert.assertFalse(otherPlugin.shouldReExecute(1));

    plugin.beforeExecute(1, false);
    hook.run(failure(new RuntimeException("other")));
    Assert.assertFalse(plugin.shouldReExecute(1));
  }

  private static ExecuteWithHookContext initialize(ReExecuteOnWriteConflictPlugin plugin) {
    Driver driver = Mockito.mock(Driver.class);
    HookRunner hookRunner = Mockito.mock(HookRunner.class);
    Mockito.when(driver.getHookRunner()).thenReturn(hookRunner);
    plugin.initialize(driver);

    ArgumentCaptor<ExecuteWithHookContext> captor = ArgumentCaptor.forClass(ExecuteWithHookContext.class);
    Mockito.verify(hookRunner).addOnFailureHook(captor.capture());
    return captor.getValue();
  }

  private static HookContext failure(Throwable exception) throws Exception {
    HookContext context = new HookContext(null, QueryState.getNewQueryState(new HiveConf(), null), null, null, null,
        null, null, null, null, false, null, null);
    context.setHookType(HookContext.HookType.ON_FAILURE_HOOK);
    context.setException(exception);
    return context;
  }
}
