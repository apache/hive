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

package org.apache.iceberg.mr.hive.writer;

import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.ThreadPools;

/**
 * Loads values on a pool of its own ahead of their use, in the order they are expected to be used, at most a window of
 * them at a time: the window bounds what is held, whatever the order of use. A key not loaded ahead (another order, or
 * not expected) is loaded when it is used. One thread uses the values; {@link #close} cancels what is still loading.
 */
class BoundedPreloader<K, V> implements AutoCloseable {
  private final Function<K, V> load;
  private final int window;
  private final ExecutorService pool;
  private final Iterator<K> ahead;
  private final Map<K, Future<V>> loading = Maps.newHashMap();
  private final Set<K> used = Sets.newHashSet();

  BoundedPreloader(Function<K, V> load, List<K> expectedOrder, int threads, String poolName) {
    this.load = load;
    this.window = 2 * threads;
    this.pool = ThreadPools.newFixedThreadPool(poolName, threads);
    this.ahead = expectedOrder.iterator();
    loadAhead();
  }

  /** The value of the key: loaded ahead, or loaded now. */
  V get(K key) {
    used.add(key);
    Future<V> future = loading.remove(key);
    if (future == null) {
      return load.apply(key);
    }
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new UncheckedIOException(new InterruptedIOException("Interrupted while loading " + key));
    } catch (ExecutionException e) {
      throw e.getCause() instanceof RuntimeException runtime ? runtime : new RuntimeException(e.getCause());
    } finally {
      loadAhead();
    }
  }

  private void loadAhead() {
    while (loading.size() < window && ahead.hasNext()) {
      K key = ahead.next();
      if (!used.contains(key)) {
        loading.put(key, pool.submit(() -> load.apply(key)));
      }
    }
  }

  /** The values loaded or loading ahead that are not used yet. */
  int heldAhead() {
    return loading.size();
  }

  @Override
  public void close() {
    loading.values().forEach(future -> future.cancel(true));
    loading.clear();
    pool.shutdownNow();
    try {
      pool.awaitTermination(1, TimeUnit.MINUTES);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
