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
package org.apache.hadoop.hive.llap;

import com.google.common.annotations.VisibleForTesting;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.statistics.IOStatistics;
import org.apache.hadoop.fs.statistics.IOStatisticsContext;
import org.apache.hadoop.fs.statistics.MeanStatistic;
import org.apache.tez.common.counters.CounterGroup;
import org.apache.tez.common.counters.FileSystemCounter;
import org.apache.tez.common.counters.LimitExceededException;
import org.apache.tez.common.counters.TezCounters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.ThreadMXBean;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;


/**
 * Convenience class for handling thread local statistics for different schemes in LLAP.
 * The motivation is that thread local stats (available from FileSystem.getAllStatistics()) are in a List, which
 * doesn't guarantee that for a single scheme, a single Statistics object is returned (e.g. in case of multiple
 * namenodes). This class encapsulates that data, and takes care of merging them transparently.
 * LlapThreadLocalStatistics is used in LLAP's task ThreadPool, where the current thread's statistics is calculated by a
 * simple delta computation (before/after running the task callable), like:
 *
 * LlapThreadLocalStatistics statsBefore = new LlapThreadLocalStatistics(...);
 * LlapThreadLocalStatistics diff = new LlapThreadLocalStatistics(...).subtract(statsBefore);
 *
 * Optionally, the thread level IOStatistics (see Hadoop's IOStatisticsContext) are captured the same way, and
 * exposed in the {@link #STORAGE_STATISTICS_GROUP} counter group. Only the filesystem connectors that update the
 * thread level IOStatisticsContext (e.g. S3A) contribute to these counters.
 */
public class LlapThreadLocalStatistics {
  private static final Logger LOG = LoggerFactory.getLogger(LlapThreadLocalStatistics.class);

  public static final String STORAGE_STATISTICS_GROUP = "Storage Statistics";

  /**
   * LLAP IO related counters.
   */
  public enum LlapExecutorCounters {
    EXECUTOR_CPU_NS,
    EXECUTOR_USER_NS;
  }

  @VisibleForTesting
  Map<String, LlapFileSystemStatisticsData> schemeToThreadLocalStats = new HashMap<>();
  @VisibleForTesting
  long cpuTime;
  @VisibleForTesting
  long userTime;
  // null if IOStatistics collection is disabled
  @VisibleForTesting
  LlapIOStatisticsData ioStatistics;

  /**
   * In this constructor we create a snapshot of the current thread local statistics and take care of merging the
   * ones that belong to the same scheme.
   */
  public LlapThreadLocalStatistics(ThreadMXBean mxBean) {
    this(mxBean, FileSystem.getAllStatistics());
  }

  /**
   * @param ioStatisticsContext the thread's IOStatisticsContext to snapshot, or null to not collect IOStatistics.
   *                            The same instance has to be passed for the snapshots before and after a task, see
   *                            {@link #getIOStatisticsContext(boolean)}.
   */
  public LlapThreadLocalStatistics(ThreadMXBean mxBean, IOStatisticsContext ioStatisticsContext) {
    this(mxBean, FileSystem.getAllStatistics(),
        ioStatisticsContext == null ? null : ioStatisticsContext.snapshot());
  }

  /**
   * Returns the current thread's IOStatisticsContext if IOStatistics should be collected, otherwise null.
   * Hadoop only keeps a weak reference to a thread's context, so the caller has to keep a reference to it until the
   * snapshot after the task. Otherwise the context can be garbage collected in the meantime, and the filesystem
   * streams that captured it on open merge their statistics into an instance that is no longer returned for the
   * thread.
   */
  public static IOStatisticsContext getIOStatisticsContext(boolean collectIOStatistics) {
    return collectIOStatistics ? IOStatisticsContext.getCurrentIOStatisticsContext() : null;
  }

  public LlapThreadLocalStatistics(ThreadMXBean mxBean, List<FileSystem.Statistics> allStatistics) {
    this(mxBean, allStatistics, null);
  }

  /**
   * Merges the list to a map.
   * Input list:
   * 1. FileSystem.Statistics (scheme: file)
   * 2. FileSystem.Statistics (scheme: hdfs)
   * 3. FileSystem.Statistics (scheme: hdfs)
   * Output map:
   * file : LlapThreadLocalStatistics.StatisticsData (1)
   * hdfs : LlapThreadLocalStatistics.StatisticsData (2 + 3)
   */
  public LlapThreadLocalStatistics(ThreadMXBean mxBean, List<FileSystem.Statistics> allStatistics,
      IOStatistics threadIOStatistics) {
    cpuTime = mxBean == null ? -1 : mxBean.getCurrentThreadCpuTime();
    userTime = mxBean == null ? -1 : mxBean.getCurrentThreadUserTime();

    for (FileSystem.Statistics statistics : allStatistics) {
      schemeToThreadLocalStats.merge(statistics.getScheme(),
          new LlapFileSystemStatisticsData(statistics.getThreadStatistics()),
          (statsCurrent, statsNew) -> statsCurrent.merge(statistics.getThreadStatistics()));
    }

    if (threadIOStatistics != null) {
      ioStatistics = new LlapIOStatisticsData(threadIOStatistics);
    }
  }

  // This method iterates on the other LlapThreadLocalStatistics's schemes, and subtract them from this one if it's
  // present here too.
  public LlapThreadLocalStatistics subtract(LlapThreadLocalStatistics other) {
    for (Map.Entry<String, LlapFileSystemStatisticsData> otherStats :
        other.schemeToThreadLocalStats.entrySet()){
      schemeToThreadLocalStats.computeIfPresent(otherStats.getKey(),
          (thisScheme, stats) -> stats.subtract(otherStats.getValue()));
    }

    cpuTime -= other.cpuTime;
    userTime -= other.userTime;

    if (ioStatistics != null) {
      ioStatistics.subtract(other.ioStatistics);
    }

    return this;
  }

  public void fill(TezCounters tezCounters) {
    for (Map.Entry<String, LlapFileSystemStatisticsData> threadLocalStats :
        schemeToThreadLocalStats.entrySet()){
      String scheme = threadLocalStats.getKey();
      LlapFileSystemStatisticsData stats = threadLocalStats.getValue();
      tezCounters.findCounter(scheme, FileSystemCounter.BYTES_READ).increment(stats.bytesRead);
      tezCounters.findCounter(scheme, FileSystemCounter.BYTES_WRITTEN).increment(stats.bytesWritten);
      tezCounters.findCounter(scheme, FileSystemCounter.READ_OPS).increment(stats.readOps);
      tezCounters.findCounter(scheme, FileSystemCounter.LARGE_READ_OPS).increment(stats.largeReadOps);
      tezCounters.findCounter(scheme, FileSystemCounter.WRITE_OPS).increment(stats.writeOps);
    }

    if (cpuTime >= 0 && userTime >= 0) {
      tezCounters.findCounter(LlapThreadLocalStatistics.LlapExecutorCounters.EXECUTOR_CPU_NS).increment(cpuTime);
      tezCounters.findCounter(LlapThreadLocalStatistics.LlapExecutorCounters.EXECUTOR_USER_NS).increment(userTime);
    }

    if (ioStatistics != null) {
      ioStatistics.fill(tezCounters);
    }
  }

  public String toString(){
    return String.format("LlapThreadLocalStatistics: %s, ioStatistics: %s", schemeToThreadLocalStats.toString(),
        ioStatistics);
  }

  /**
   * Convenience class over Hadoop's FileSystem.Statistics.StatisticsData.
   * Unfortunately, neither the fields, nor the convenience methods (e.g. StatisticsData.add, StatisticsData.negate)
   * are available here as they are package protected, so we cannot reuse them.
   */
  public static class LlapFileSystemStatisticsData {
    long bytesRead;
    long bytesWritten;
    int readOps;
    int largeReadOps;
    int writeOps;

    public LlapFileSystemStatisticsData(FileSystem.Statistics.StatisticsData fsStats) {
      this.bytesRead = fsStats.getBytesRead();
      this.bytesWritten = fsStats.getBytesWritten();
      this.readOps = fsStats.getReadOps();
      this.largeReadOps = fsStats.getLargeReadOps();
      this.writeOps = fsStats.getWriteOps();
    }

    @Override
    public String toString() {
      StringBuilder sb = new StringBuilder();
      sb.append(" bytesRead: ").append(bytesRead);
      sb.append(" bytesWritten: ").append(bytesWritten);
      sb.append(" readOps: ").append(readOps);
      sb.append(" largeReadOps: ").append(largeReadOps);
      sb.append(" writeOps: ").append(writeOps);
      return sb.toString();
    }

    public LlapFileSystemStatisticsData merge(FileSystem.Statistics.StatisticsData other) {
      this.bytesRead += other.getBytesRead();
      this.bytesWritten += other.getBytesWritten();
      this.readOps += other.getReadOps();
      this.largeReadOps += other.getLargeReadOps();
      this.writeOps += other.getWriteOps();
      return this;
    }

    public LlapFileSystemStatisticsData subtract(LlapFileSystemStatisticsData other) {
      if (other == null){
        return this;
      }
      this.bytesRead -= other.bytesRead;
      this.bytesWritten -= other.bytesWritten;
      this.readOps -= other.readOps;
      this.largeReadOps -= other.largeReadOps;
      this.writeOps -= other.writeOps;
      return this;
    }
  }

  /**
   * Snapshot of the aggregatable parts of a thread's IOStatistics.
   * Only the counters and the sums of the mean statistics are kept, as they can be summed up on DAG level
   * (e.g. "action_http_get_request.mean" holds the samples and the total duration of http GET requests).
   * Gauges, minimums and maximums are dropped: summing them up across tasks doesn't give a meaningful value.
   */
  public static class LlapIOStatisticsData {
    @VisibleForTesting
    final Map<String, Long> counters = new HashMap<>();
    @VisibleForTesting
    final Map<String, Long> meanSums = new HashMap<>();

    public LlapIOStatisticsData(IOStatistics ioStatistics) {
      counters.putAll(ioStatistics.counters());
      for (Map.Entry<String, MeanStatistic> mean : ioStatistics.meanStatistics().entrySet()) {
        meanSums.put(mean.getKey(), mean.getValue().getSum());
      }
    }

    /**
     * Subtracts the values of an earlier snapshot of the same thread.
     * A value smaller than the earlier one means that the thread's IOStatisticsContext was reset in between
     * (Tez does that when initializing a task), in which case the current value is the delta itself.
     */
    public LlapIOStatisticsData subtract(LlapIOStatisticsData other) {
      if (other == null) {
        return this;
      }
      subtract(counters, other.counters);
      subtract(meanSums, other.meanSums);
      return this;
    }

    private static void subtract(Map<String, Long> current, Map<String, Long> earlier) {
      current.replaceAll((key, value) -> {
        long earlierValue = earlier.getOrDefault(key, 0L);
        return value >= earlierValue ? value - earlierValue : value;
      });
    }

    /**
     * Adds the statistics to the {@link #STORAGE_STATISTICS_GROUP} counter group, e.g.:
     * action_http_get_request -> ACTION_HTTP_GET_REQUEST
     * action_http_get_request.mean (sum) -> ACTION_HTTP_GET_REQUEST.MEAN.SUM
     */
    public void fill(TezCounters tezCounters) {
      boolean hasValues = counters.values().stream().anyMatch(value -> value > 0)
          || meanSums.values().stream().anyMatch(value -> value > 0);
      if (!hasValues) {
        return;
      }
      try {
        CounterGroup group = tezCounters.getGroup(STORAGE_STATISTICS_GROUP);
        counters.forEach((key, value) -> increment(group, key, value));
        meanSums.forEach((key, value) -> increment(group, key + ".sum", value));
      } catch (LimitExceededException e) {
        LOG.warn("Cannot add more storage statistics to the counters, consider increasing tez.counters.max", e);
      }
    }

    private static void increment(CounterGroup group, String name, long value) {
      if (value > 0) {
        group.findCounter(name.toUpperCase(Locale.ROOT)).increment(value);
      }
    }

    @Override
    public String toString() {
      return "counters: " + counters + " meanSums: " + meanSums;
    }
  }
}
