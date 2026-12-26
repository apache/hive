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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.statistics.IOStatisticsAggregator;
import org.apache.hadoop.fs.statistics.IOStatisticsContext;
import org.apache.hadoop.fs.statistics.IOStatisticsSnapshot;
import org.apache.hadoop.fs.statistics.MeanStatistic;
import org.apache.tez.common.counters.CounterGroup;
import org.apache.tez.common.counters.TezCounters;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class TestLlapThreadLocalStatistics {

  private static final ThreadMXBean mxBean = LlapUtil.initThreadMxBean();
  private static final String FILE = "file";
  private static final String HDFS = "hdfs";

  @Test
  public void testEmptyStatistics() {
    LlapThreadLocalStatistics before = new LlapThreadLocalStatistics(mxBean, new ArrayList<>());
    LlapThreadLocalStatistics after = new LlapThreadLocalStatistics(mxBean, new ArrayList<>());
    Assert.assertEquals(0, after.subtract(before).schemeToThreadLocalStats.keySet().size());
  }

  @Test
  public void testCpuTimeUserTime() throws Exception {
    LlapThreadLocalStatistics before = new LlapThreadLocalStatistics(mxBean, new ArrayList<>());
    Assert.assertTrue("cpuTime should be >0", before.cpuTime > 0);
    Assert.assertTrue("userTime should be >0", before.userTime > 0);

    Thread.sleep(100);

    LlapThreadLocalStatistics after = new LlapThreadLocalStatistics(mxBean, new ArrayList<>());
    Assert.assertTrue("cpuTime should increase", after.cpuTime > before.cpuTime);
    // userTime assertion is flaky, not checked here
  }

  @Test
  public void testCountersMergedForTheSameScheme() {
    LlapThreadLocalStatistics stats = new LlapThreadLocalStatistics(mxBean,
        createMockStatistics(new String[]{FILE, HDFS, HDFS}, new Integer[]{1, 1, 1}));
    Assert.assertEquals(1, stats.schemeToThreadLocalStats.get(FILE).bytesRead);
    Assert.assertEquals(2, stats.schemeToThreadLocalStats.get(HDFS).bytesRead);
  }

  @Test
  public void testCountersBeforeAfter() {
    LlapThreadLocalStatistics before = new LlapThreadLocalStatistics(mxBean,
        createMockStatistics(new String[]{FILE, HDFS, HDFS}, new Integer[]{1, 1, 1}));
    LlapThreadLocalStatistics after = new LlapThreadLocalStatistics(mxBean,
        createMockStatistics(new String[]{FILE, HDFS, HDFS}, new Integer[]{3, 1, 4}));

    Assert.assertEquals(1, before.schemeToThreadLocalStats.get(FILE).bytesRead);
    Assert.assertEquals(2, before.schemeToThreadLocalStats.get(HDFS).bytesRead);
    Assert.assertEquals(3, after.schemeToThreadLocalStats.get(FILE).bytesRead);
    Assert.assertEquals(5, after.schemeToThreadLocalStats.get(HDFS).bytesRead);

    after.subtract(before);

    // file: 3 - 1
    Assert.assertEquals(2, after.schemeToThreadLocalStats.get(FILE).bytesRead);
    // hdfs: (1 + 4) - (1 + 1)
    Assert.assertEquals(3, after.schemeToThreadLocalStats.get(HDFS).bytesRead);
  }

  @Test
  public void testIOStatisticsNotCollectedByDefault() {
    LlapThreadLocalStatistics stats = new LlapThreadLocalStatistics(mxBean, new ArrayList<>());
    Assert.assertNull(stats.ioStatistics);

    TezCounters counters = new TezCounters();
    stats.fill(counters);
    Assert.assertFalse(Iterables.contains(counters.getGroupNames(), LlapThreadLocalStatistics.STORAGE_STATISTICS_GROUP));
  }

  @Test
  public void testNoStorageStatisticsGroupWithoutChanges() {
    // e.g. a task served from LLAP cache doesn't touch the filesystem
    TezCounters counters = new TezCounters();
    new LlapThreadLocalStatistics(mxBean, new ArrayList<>(), createIOStatistics(10, 2, 30))
        .subtract(new LlapThreadLocalStatistics(mxBean, new ArrayList<>(), createIOStatistics(10, 2, 30)))
        .fill(counters);
    Assert.assertFalse(Iterables.contains(counters.getGroupNames(), LlapThreadLocalStatistics.STORAGE_STATISTICS_GROUP));
  }

  @Test
  public void testIOStatisticsBeforeAfter() {
    IOStatisticsSnapshot before = createIOStatistics(10, 2, 30);
    IOStatisticsSnapshot after = createIOStatistics(25, 5, 100);
    // a counter that hasn't changed during the task, shouldn't be present in the counters
    before.setCounter("op_exists", 4);
    after.setCounter("op_exists", 4);
    // gauges are not aggregatable on DAG level, so they're ignored
    after.setGauge("stream_write_block_uploads_pending", 3);

    TezCounters counters = new TezCounters();
    new LlapThreadLocalStatistics(mxBean, new ArrayList<>(), after)
        .subtract(new LlapThreadLocalStatistics(mxBean, new ArrayList<>(), before))
        .fill(counters);

    CounterGroup group = counters.getGroup(LlapThreadLocalStatistics.STORAGE_STATISTICS_GROUP);
    Assert.assertEquals(2, group.size());
    // 25 - 10
    Assert.assertEquals(15, group.findCounter("ACTION_HTTP_GET_REQUEST").getValue());
    // 100 - 30
    Assert.assertEquals(70, group.findCounter("ACTION_HTTP_GET_REQUEST.MEAN.SUM").getValue());
  }

  @Test
  public void testIOStatisticsContextResetDuringTask() {
    // Tez resets the thread's IOStatisticsContext when initializing a task, so the value after the task can be
    // smaller than the value before the task, in which case the value after the task is the delta
    IOStatisticsSnapshot before = createIOStatistics(40, 8, 400);
    IOStatisticsSnapshot after = createIOStatistics(15, 3, 120);

    TezCounters counters = new TezCounters();
    new LlapThreadLocalStatistics(mxBean, new ArrayList<>(), after)
        .subtract(new LlapThreadLocalStatistics(mxBean, new ArrayList<>(), before))
        .fill(counters);

    CounterGroup group = counters.getGroup(LlapThreadLocalStatistics.STORAGE_STATISTICS_GROUP);
    Assert.assertEquals(15, group.findCounter("ACTION_HTTP_GET_REQUEST").getValue());
    Assert.assertEquals(120, group.findCounter("ACTION_HTTP_GET_REQUEST.MEAN.SUM").getValue());
  }

  @Test
  public void testIOStatisticsAccumulatedAcrossCallables() {
    // multiple LLAP IO callables can fill the same counters of a fragment
    TezCounters counters = new TezCounters();
    new LlapThreadLocalStatistics(mxBean, new ArrayList<>(), createIOStatistics(5, 1, 10)).fill(counters);
    new LlapThreadLocalStatistics(mxBean, new ArrayList<>(), createIOStatistics(7, 2, 20)).fill(counters);

    CounterGroup group = counters.getGroup(LlapThreadLocalStatistics.STORAGE_STATISTICS_GROUP);
    Assert.assertEquals(12, group.findCounter("ACTION_HTTP_GET_REQUEST").getValue());
    Assert.assertEquals(30, group.findCounter("ACTION_HTTP_GET_REQUEST.MEAN.SUM").getValue());
  }

  @Test
  public void testIOStatisticsFromThreadContext() {
    Assume.assumeTrue("thread level IOStatistics is disabled", IOStatisticsContext.enabled());
    IOStatisticsContext context = IOStatisticsContext.getCurrentIOStatisticsContext();
    context.reset();
    context.getAggregator().aggregate(createIOStatistics(3, 1, 50));

    IOStatisticsContext taskContext = LlapThreadLocalStatistics.getIOStatisticsContext(true);
    LlapThreadLocalStatistics before = new LlapThreadLocalStatistics(mxBean, taskContext);
    // what a filesystem stream does on close: merges its statistics into the thread's context
    context.getAggregator().aggregate(createIOStatistics(4, 2, 60));
    LlapThreadLocalStatistics after = new LlapThreadLocalStatistics(mxBean, taskContext);

    TezCounters counters = new TezCounters();
    after.subtract(before).fill(counters);

    CounterGroup group = counters.getGroup(LlapThreadLocalStatistics.STORAGE_STATISTICS_GROUP);
    Assert.assertEquals(4, group.findCounter("ACTION_HTTP_GET_REQUEST").getValue());
    Assert.assertEquals(60, group.findCounter("ACTION_HTTP_GET_REQUEST.MEAN.SUM").getValue());
    context.reset();
  }

  @Test
  public void testIOStatisticsContextReplacedDuringTask() {
    Assume.assumeTrue("thread level IOStatistics is disabled", IOStatisticsContext.enabled());
    IOStatisticsContext taskContext = LlapThreadLocalStatistics.getIOStatisticsContext(true);
    taskContext.reset();
    LlapThreadLocalStatistics before = new LlapThreadLocalStatistics(mxBean, taskContext);
    // a stream captures the thread's context on open
    IOStatisticsAggregator streamAggregator = IOStatisticsContext.getCurrentIOStatisticsContext().getAggregator();
    // Hadoop only weakly references the thread's context, after a GC a new one is returned for the thread
    IOStatisticsContext.setThreadIOStatisticsContext(null);
    Assert.assertNotSame(taskContext, IOStatisticsContext.getCurrentIOStatisticsContext());
    // the stream merges its statistics on close into the context it captured
    streamAggregator.aggregate(createIOStatistics(4, 2, 60));
    LlapThreadLocalStatistics after = new LlapThreadLocalStatistics(mxBean, taskContext);

    TezCounters counters = new TezCounters();
    after.subtract(before).fill(counters);

    CounterGroup group = counters.getGroup(LlapThreadLocalStatistics.STORAGE_STATISTICS_GROUP);
    Assert.assertEquals(4, group.findCounter("ACTION_HTTP_GET_REQUEST").getValue());
    Assert.assertEquals(60, group.findCounter("ACTION_HTTP_GET_REQUEST.MEAN.SUM").getValue());
    IOStatisticsContext.setThreadIOStatisticsContext(null);
  }

  @Test
  public void testIOStatisticsContextNotCollected() {
    Assert.assertNull(LlapThreadLocalStatistics.getIOStatisticsContext(false));
    Assert.assertNull(new LlapThreadLocalStatistics(mxBean, (IOStatisticsContext) null).ioStatistics);
  }

  private IOStatisticsSnapshot createIOStatistics(long requests, long meanSamples, long meanSum) {
    IOStatisticsSnapshot stats = new IOStatisticsSnapshot();
    stats.setCounter("action_http_get_request", requests);
    stats.setMeanStatistic("action_http_get_request.mean", new MeanStatistic(meanSamples, meanSum));
    return stats;
  }

  private List<FileSystem.Statistics> createMockStatistics(String[] schemes, Integer[] values) {
    return IntStream.range(0, schemes.length).mapToObj(i -> {
      FileSystem.Statistics stat = new FileSystem.Statistics(schemes[i]);
      stat.incrementBytesRead(values[i]);
      return stat;
    }).collect(Collectors.toList());
  }
}
