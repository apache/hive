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
package org.apache.hadoop.hive.llap.daemon.impl;

import java.lang.management.ThreadMXBean;
import java.lang.reflect.Field;
import java.util.Stack;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.fs.statistics.IOStatisticsContext;
import org.apache.hadoop.hive.llap.LlapThreadLocalStatistics;
import org.apache.hadoop.hive.llap.LlapUtil;
import org.apache.hadoop.hive.llap.io.encoded.TezCounterSource;
import org.apache.tez.common.CallableWithNdc;
import org.apache.tez.common.counters.FileSystemCounter;
import org.apache.tez.common.counters.TezCounters;
import org.apache.tez.runtime.task.TaskRunner2Callable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Custom thread pool implementation that records per thread file system statistics in TezCounters.
 * The way it works is we capture before and after snapshots of file system thread statistics,
 * compute the delta difference in statistics and update them in tez task counters.
 */
public class StatsRecordingThreadPool extends ThreadPoolExecutor {
  private static final Logger LOG = LoggerFactory.getLogger(StatsRecordingThreadPool.class);
  // uncaught exception handler that will be set for all threads before execution
  private Thread.UncaughtExceptionHandler uncaughtExceptionHandler;
  private final ThreadMXBean mxBean;
  private final boolean collectIOStatistics;

  public StatsRecordingThreadPool(final int corePoolSize, final int maximumPoolSize,
      final long keepAliveTime,
      final TimeUnit unit,
      final BlockingQueue<Runnable> workQueue,
      final ThreadFactory threadFactory) {
    this(corePoolSize, maximumPoolSize, keepAliveTime, unit, workQueue, threadFactory, null);
  }

  public StatsRecordingThreadPool(final int corePoolSize, final int maximumPoolSize,
      final long keepAliveTime,
      final TimeUnit unit,
      final BlockingQueue<Runnable> workQueue,
      final ThreadFactory threadFactory, Thread.UncaughtExceptionHandler handler) {
    this(corePoolSize, maximumPoolSize, keepAliveTime, unit, workQueue, threadFactory, handler, false);
  }

  /**
   * @param collectIOStatistics whether to add the thread level IOStatistics of the executed callables to their
   *                            counters, see {@link LlapThreadLocalStatistics}
   */
  public StatsRecordingThreadPool(final int corePoolSize, final int maximumPoolSize,
      final long keepAliveTime,
      final TimeUnit unit,
      final BlockingQueue<Runnable> workQueue,
      final ThreadFactory threadFactory, Thread.UncaughtExceptionHandler handler,
      final boolean collectIOStatistics) {
    super(corePoolSize, maximumPoolSize, keepAliveTime, unit, workQueue, threadFactory);
    this.uncaughtExceptionHandler = handler;
    this.mxBean = LlapUtil.initThreadMxBean();
    this.collectIOStatistics = collectIOStatistics;
  }

  @Override
  protected <T> RunnableFuture<T> newTaskFor(final Callable<T> callable) {
    return new FutureTask(new WrappedCallable(callable, uncaughtExceptionHandler, mxBean, collectIOStatistics));
  }

  public void setUncaughtExceptionHandler(Thread.UncaughtExceptionHandler handler) {
    this.uncaughtExceptionHandler = handler;
  }

  /**
   * Callable that wraps the actual callable submitted to the thread pool and invokes completion
   * listener in finally block.
   *
   * @param <V> - actual callable
   */
  private static class WrappedCallable<V> implements Callable<V> {
    private Callable<V> actualCallable;
    private Thread.UncaughtExceptionHandler uncaughtExceptionHandler;
    private ThreadMXBean mxBean;
    private final boolean collectIOStatistics;

    WrappedCallable(final Callable<V> callable,
        final Thread.UncaughtExceptionHandler uncaughtExceptionHandler, ThreadMXBean mxBean,
        boolean collectIOStatistics) {
      this.actualCallable = callable;
      this.uncaughtExceptionHandler = uncaughtExceptionHandler;
      this.mxBean = mxBean;
      this.collectIOStatistics = collectIOStatistics;
    }

    @Override
    public V call() throws Exception {
      Thread thread = Thread.currentThread();

      // setup uncaught exception handler for the current thread
      if (uncaughtExceptionHandler != null) {
        thread.setUncaughtExceptionHandler(uncaughtExceptionHandler);
      }

      // clone thread local file system statistics
      IOStatisticsContext ioStatisticsContext = LlapThreadLocalStatistics.getIOStatisticsContext(collectIOStatistics);
      LlapThreadLocalStatistics statsBefore = new LlapThreadLocalStatistics(mxBean, ioStatisticsContext);
      setupMDCFromNDC(actualCallable);
      try {
        return actualCallable.call();
      } finally {
        updateCounters(statsBefore, ioStatisticsContext, actualCallable);
        MDC.clear();
      }
    }

    private void setupMDCFromNDC(final Callable<V> actualCallable) {
      if (actualCallable instanceof CallableWithNdc) {
        CallableWithNdc callableWithNdc = (CallableWithNdc) actualCallable;
        try {
          // CallableWithNdc inherits from NDC only when call() is invoked. CallableWithNdc has to
          // extended to provide access to its ndcStack that is cloned during creation. Until, then
          // we will use reflection to access the private field.
          // FIXME: HIVE-14243 follow to remove this reflection
          Field field = callableWithNdc.getClass().getSuperclass().getDeclaredField("ndcStack");
          field.setAccessible(true);
          Stack ndcStack = (Stack) field.get(callableWithNdc);

          final Stack clonedStack = (Stack) ndcStack.clone();
          final String fragmentId = (String) clonedStack.pop();
          final String queryId = (String) clonedStack.pop();
          final String dagId = (String) clonedStack.pop();
          MDC.put("dagId", dagId);
          MDC.put("queryId", queryId);
          MDC.put("fragmentId", fragmentId);
          if (LOG.isDebugEnabled()) {
            LOG.debug("Received dagId: {} queryId: {} instanceType: {}",
                dagId, queryId, actualCallable.getClass().getSimpleName());
          }
        } catch (Exception e) {
          LOG.warn("Not setting up MDC as NDC stack cannot be accessed reflectively for" +
                  " instance type: {} exception type: {}",
              actualCallable.getClass().getSimpleName(), e.getClass().getSimpleName());
        }
      } else {
        LOG.warn("Not setting up MDC as unknown callable instance type received: {}",
            actualCallable.getClass().getSimpleName());
      }
    }

    private void updateCounters(final LlapThreadLocalStatistics statsBefore,
        final IOStatisticsContext ioStatisticsContext, final Callable<V> actualCallable) {
      Thread thread = Thread.currentThread();
      final TezCounters tezCounters = getTezCounters(actualCallable);

      if (tezCounters != null) {
        if (statsBefore != null) {
          LlapThreadLocalStatistics currentStats = new LlapThreadLocalStatistics(mxBean, ioStatisticsContext);
          currentStats.subtract(statsBefore).fill(tezCounters);

          if (LOG.isDebugEnabled()) {
            LOG.debug("Updated stats: instance: {} thread name: {} thread id: {} stats: {}",
                actualCallable.getClass().getSimpleName(), thread.getName(), thread.getId(), currentStats);
          }
        } else {
          LOG.warn("File system statistics snapshot before execution of thread is null." +
                  "Thread name: {} id: {}", thread.getName(), thread.getId());
        }
      } else {
        LOG.warn("TezCounters is null for callable type: {}",
            actualCallable.getClass().getSimpleName());
      }
    }
  }

  private static <V> TezCounters getTezCounters(Callable<V> actualCallable) {
    TezCounters tezCounters = null;
    // add tez counters for task execution and llap io
    if (actualCallable instanceof TaskRunner2Callable) {
      TaskRunner2Callable taskRunner2Callable = (TaskRunner2Callable) actualCallable;
      // counters for task execution side
      tezCounters = taskRunner2Callable.addAndGetTezCounter(FileSystemCounter.class.getName());
    } else if (actualCallable instanceof TezCounterSource) {
      // Other counter sources (currently used in LLAP IO).
      tezCounters = ((TezCounterSource) actualCallable).getTezCounters();
    } else {
      LOG.warn("Unexpected callable {}; cannot get counters", actualCallable);
    }
    return tezCounters;
  }
}
