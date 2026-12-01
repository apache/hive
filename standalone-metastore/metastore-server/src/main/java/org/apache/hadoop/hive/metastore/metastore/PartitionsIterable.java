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

package org.apache.hadoop.hive.metastore.metastore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.RawStore;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.client.builder.GetPartitionsArgs;
import org.apache.hadoop.hive.metastore.metastore.iface.TableStore;

/**
 * PartitionsIterable - effectively a lazy Iterable&lt;List&lt;Partition&gt;&gt;
 * Similar to {@link org.apache.hadoop.hive.metastore.PartitionIterable}, but
 * each iteration step returns up to {@code batchSize} partitions. Because a metastore
 * lookup by name can return fewer objects than names requested (missing partitions),
 * one step may fetch more than once until the batch is full or the names are exhausted.
 * Each lookup requests only as many names as the current batch still has room for.
 * Lookups that return nothing are skipped, including a trailing run of missing names,
 * so the iterator never yields an empty list. A lookup that returns more partitions
 * than the batch has room for is split across the following steps.
 * Note that remove() is an illegal call on this, and will result in an
 * IllegalStateException.
 */
public class PartitionsIterable implements Iterable<List<Partition>> {

  private final TableStore tableStore;
  private final int batchSize;
  private final TableName tableName;
  private final List<String> partNames;

  @Override
  public Iterator<List<Partition>> iterator() {
    if (partNames.isEmpty()) {
      return Collections.emptyIterator();
    }

    return new Iterator<>() {
      private final Iterator<String> partitionNamesIter = partNames.iterator();
      /** Null until the next batch has been fetched. An empty list means the names are exhausted. */
      private List<Partition> nextBatch;
      /** Partitions from a lookup that did not fit in the batch already returned. */
      private List<Partition> remainder;

      @Override
      public boolean hasNext() {
        if (nextBatch == null) {
          nextBatch = readBatch();
        }
        return !nextBatch.isEmpty();
      }

      @Override
      public List<Partition> next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        List<Partition> result = nextBatch;
        nextBatch = null;
        return result;
      }

      private List<Partition> readBatch() {
        List<Partition> result = new ArrayList<>(batchSize);
        if (remainder != null) {
          List<Partition> pending = remainder;
          remainder = null;
          fillBatch(result, pending);
        }
        while (result.size() < batchSize && partitionNamesIter.hasNext()) {
          fillBatch(result, nextPartitions(nextNames(batchSize)));
        }
        return result;
      }

      private void fillBatch(List<Partition> result, List<Partition> fetched) {
        if (fetched.isEmpty()) {
          return;
        }
        int space = batchSize - result.size();
        if (fetched.size() <= space) {
          result.addAll(fetched);
        } else {
          result.addAll(fetched.subList(0, space));
          remainder = new ArrayList<>(fetched.subList(space, fetched.size()));
        }
      }

      private List<String> nextNames(int limit) {
        List<String> nameBatch = new ArrayList<>(limit);
        for (int i = 0; i < limit && partitionNamesIter.hasNext(); i++) {
          nameBatch.add(partitionNamesIter.next());
        }
        return nameBatch;
      }

      private List<Partition> nextPartitions(List<String> nameBatch) {
        try {
          GetPartitionsArgs.GetPartitionsArgsBuilder argsBuilder =
              new GetPartitionsArgs.GetPartitionsArgsBuilder().partNames(nameBatch);
          List<Partition> partitions = tableStore.getPartitionsByNames(tableName, argsBuilder.build());
          return partitions == null ? Collections.emptyList() : partitions;
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      }

      @Override
      public void remove() {
        throw new IllegalStateException(
            "PartitionsIterable is a read-only iterable and remove() is unsupported");
      }
    };
  }

  public static PartitionsIterable create(RawStore ms, TableName tableName, int batchSize)
      throws MetaException {
    List<String> partNames = ms.listPartitionNames(
        tableName.getCat(), tableName.getDb(), tableName.getTable(), (short) -1);
    return create(ms.unwrap(TableStore.class), tableName, batchSize, partNames);
  }

  public static PartitionsIterable create(TableStore tableStore, TableName tableName,
      int batchSize, List<String> partNames) throws MetaException {
    return new PartitionsIterable(tableStore, tableName, batchSize, partNames);
  }

  private PartitionsIterable(TableStore tableStore,
                             TableName tableName,
                             int batchSize,
                             List<String> partNames) {
    this.tableStore = Objects.requireNonNull(tableStore);
    this.tableName = Objects.requireNonNull(tableName);
    this.partNames = Objects.requireNonNull(partNames);
    this.batchSize = batchSize <= 0 ? 1000 : batchSize;
  }
}
