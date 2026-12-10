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
package org.apache.hadoop.hive.ql.exec.tez.monitoring;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConfForTest;
import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.exec.tez.TezSession;
import org.apache.hadoop.hive.ql.log.PerfLogger;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.tez.common.counters.TezCounters;
import org.apache.tez.dag.api.DAG;
import org.apache.tez.dag.api.TezException;
import org.apache.tez.dag.api.Vertex;
import org.apache.tez.dag.api.client.DAGClient;
import org.apache.tez.dag.api.client.DAGStatus;
import org.apache.tez.dag.api.client.Progress;
import org.apache.tez.dag.api.client.StatusGetOpts;
import org.apache.tez.dag.api.client.VertexStatus;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * Verifies that summary printing fetches DAG and vertex counters once per query across
 * summary tables, DAG edges, and filesystem schemes.
 */
@RunWith(MockitoJUnitRunner.class)
public class TestTezJobMonitorSummary {

  private static final String MAP_1 = "Map 1";
  private static final String MAP_8 = "Map 8";
  private static final String REDUCER_2 = "Reducer 2";
  private static final String REDUCER_3 = "Reducer 3";
  private static final String REDUCER_4 = "Reducer 4";
  private static final Set<StatusGetOpts> COUNTER_OPTS = Collections.singleton(StatusGetOpts.GET_COUNTERS);

  @Mock
  private TezSession session;
  @Mock
  private DAGClient dagClient;
  @Mock
  private DAG dag;
  @Mock
  private Context context;
  @Mock
  private PerfLogger perfLogger;
  @Mock
  private DAGStatus dagStatus;
  @Mock
  private Progress mapProgress;
  @Mock
  private Progress map8Progress;
  @Mock
  private Progress reducerProgress;
  @Mock
  private Progress reducer3Progress;
  @Mock
  private Progress reducer4Progress;
  @Mock
  private VertexStatus mapVertexStatus;
  @Mock
  private VertexStatus map8VertexStatus;
  @Mock
  private VertexStatus reducerVertexStatus;
  @Mock
  private VertexStatus reducer3VertexStatus;
  @Mock
  private VertexStatus reducer4VertexStatus;
  @Mock
  private SessionState.LogHelper console;

  private static final class DummyS3aFileSystem extends FilterFileSystem {
    DummyS3aFileSystem() {
      super(new LocalFileSystem());
    }

    @Override
    public String getScheme() {
      return "s3a";
    }
  }

  private HiveConf conf;
  private SessionState sessionState;

  @Before
  public void setUp() {
    conf = new HiveConfForTest(getClass());
    conf.set("hive.security.authorization.manager",
        "org.apache.hadoop.hive.ql.security.authorization.plugin.sqlstd.SQLStdConfOnlyAuthorizerFactory");
    conf.setBoolVar(HiveConf.ConfVars.TEZ_EXEC_SUMMARY, true);
    conf.setBoolean(HiveConf.ConfVars.LLAP_IO_ENABLED.varname, true);
    conf.setVar(HiveConf.ConfVars.HIVE_SERVER2_TEZ_INTERACTIVE_QUEUE, "default");
    sessionState = SessionState.start(conf);

    // Register two FS schemes so FSCountersSummary runs its loop at least twice.
    FileSystem.getStatistics("file", LocalFileSystem.class);
    FileSystem.getStatistics("s3a", DummyS3aFileSystem.class);
    assertTrue(FileSystem.getAllStatistics().size() >= 2);
  }

  private void configureDagVertices() {
    // Map 8 feeds both Reducer 2 and Reducer 4.
    Vertex mapVertex = mock(Vertex.class);
    Vertex map8Vertex = mock(Vertex.class);
    Vertex reducerVertex = mock(Vertex.class);
    Vertex reducer3Vertex = mock(Vertex.class);
    Vertex reducer4Vertex = mock(Vertex.class);
    when(mapVertex.getName()).thenReturn(MAP_1);
    when(map8Vertex.getName()).thenReturn(MAP_8);
    when(reducerVertex.getName()).thenReturn(REDUCER_2);
    when(reducer3Vertex.getName()).thenReturn(REDUCER_3);
    when(mapVertex.getInputVertices()).thenReturn(Collections.emptyList());
    when(map8Vertex.getInputVertices()).thenReturn(Collections.emptyList());
    when(reducerVertex.getInputVertices()).thenReturn(Arrays.asList(mapVertex, map8Vertex));
    when(reducer3Vertex.getInputVertices()).thenReturn(Collections.singletonList(reducerVertex));
    when(reducer4Vertex.getInputVertices()).thenReturn(Arrays.asList(reducer3Vertex, map8Vertex));
    when(dag.getVertex(MAP_1)).thenReturn(mapVertex);
    when(dag.getVertex(MAP_8)).thenReturn(map8Vertex);
    when(dag.getVertex(REDUCER_2)).thenReturn(reducerVertex);
    when(dag.getVertex(REDUCER_3)).thenReturn(reducer3Vertex);
    when(dag.getVertex(REDUCER_4)).thenReturn(reducer4Vertex);
  }

  @After
  public void tearDown() throws Exception {
    if (sessionState != null) {
      sessionState.close();
    }
  }

  private Map<String, Progress> createProgressMap() {
    Map<String, Progress> progressMap = new HashMap<>();
    progressMap.put(MAP_1, mapProgress);
    progressMap.put(MAP_8, map8Progress);
    progressMap.put(REDUCER_2, reducerProgress);
    progressMap.put(REDUCER_3, reducer3Progress);
    progressMap.put(REDUCER_4, reducer4Progress);
    return progressMap;
  }

  private void configureVertexCounters(TezCounters counters) throws IOException, TezException {
    when(mapVertexStatus.getVertexCounters()).thenReturn(counters);
    when(map8VertexStatus.getVertexCounters()).thenReturn(counters);
    when(reducerVertexStatus.getVertexCounters()).thenReturn(counters);
    when(reducer3VertexStatus.getVertexCounters()).thenReturn(counters);
    when(reducer4VertexStatus.getVertexCounters()).thenReturn(counters);
    when(dagClient.getVertexStatus(eq(MAP_1), eq(COUNTER_OPTS))).thenReturn(mapVertexStatus);
    when(dagClient.getVertexStatus(eq(MAP_8), eq(COUNTER_OPTS))).thenReturn(map8VertexStatus);
    when(dagClient.getVertexStatus(eq(REDUCER_2), eq(COUNTER_OPTS))).thenReturn(reducerVertexStatus);
    when(dagClient.getVertexStatus(eq(REDUCER_3), eq(COUNTER_OPTS))).thenReturn(reducer3VertexStatus);
    when(dagClient.getVertexStatus(eq(REDUCER_4), eq(COUNTER_OPTS))).thenReturn(reducer4VertexStatus);
  }

  @Test
  public void testPrintSummaryFetchesEachVertexOnce() throws IOException, TezException {
    configureDagVertices();
    TezCounters dagCounters = new TezCounters();
    TezCounters vertexCounters = new TezCounters();
    configureVertexCounters(vertexCounters);
    when(dagStatus.getDAGCounters()).thenReturn(dagCounters);
    when(dagClient.getDagIdentifierString()).thenReturn("dag_1");
    when(dagClient.getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS))).thenReturn(dagStatus);

    TezJobMonitor monitor = new TezJobMonitor(session, Collections.emptyList(), dagClient, conf, dag,
        context, dagCounters, perfLogger);
    monitor.console = console;

    monitor.printSummary(true, createProgressMap());

    verify(dagClient).getDagIdentifierString();
    verify(dagClient, times(1)).getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_1), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_8), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_2), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_3), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_4), eq(COUNTER_OPTS));
    verifyNoMoreInteractions(dagClient);
  }

  @Test
  public void testMonitorExecutionFetchesEachVertexOnce() throws IOException, TezException {
    configureDagVertices();
    TezCounters dagCounters = new TezCounters();
    configureVertexCounters(new TezCounters());
    Map<String, Progress> progressMap = createProgressMap();
    when(dagStatus.getState()).thenReturn(DAGStatus.State.SUCCEEDED);
    when(dagStatus.getVertexProgress()).thenReturn(progressMap);
    when(dagStatus.getDAGCounters()).thenReturn(dagCounters);
    when(dagClient.getDagIdentifierString()).thenReturn("dag_exec");
    when(dagClient.getDAGStatus(isNull(), anyLong())).thenReturn(dagStatus);
    when(dagClient.getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS))).thenReturn(dagStatus);

    TezJobMonitor monitor = new TezJobMonitor(session, Collections.emptyList(), dagClient, conf, dag,
        context, dagCounters, perfLogger);
    monitor.console = console;

    assertEquals(0, monitor.monitorExecution());

    verify(dagClient, times(1)).getDAGStatus(isNull(), anyLong());
    verify(dagClient, times(1)).getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_8), eq(COUNTER_OPTS));
  }

  @Test
  public void testFsCountersSummaryRendersWithoutRpcs() {
    TezCounters counters = new TezCounters();
    DagSummaryCounters summaryCounters = new DagSummaryCounters(
        counters,
        Map.of(
            MAP_1, counters,
            MAP_8, counters,
            REDUCER_2, counters,
            REDUCER_3, counters,
            REDUCER_4, counters));

    FSCountersSummary summary = new FSCountersSummary(createProgressMap(), summaryCounters);
    summary.print(console);

    verifyNoInteractions(dagClient);
    verify(console, atLeastOnce()).printInfo(anyString());
  }

  @Test
  public void testFetchIncludesInputVertices() throws IOException, TezException {
    Vertex mapVertex = mock(Vertex.class);
    Vertex reducerVertex = mock(Vertex.class);
    when(mapVertex.getName()).thenReturn(MAP_1);
    when(reducerVertex.getInputVertices()).thenReturn(Collections.singletonList(mapVertex));
    when(dag.getVertex(REDUCER_2)).thenReturn(reducerVertex);

    TezCounters counters = new TezCounters();
    when(mapVertexStatus.getVertexCounters()).thenReturn(counters);
    when(reducerVertexStatus.getVertexCounters()).thenReturn(counters);
    when(dagClient.getVertexStatus(eq(MAP_1), eq(COUNTER_OPTS))).thenReturn(mapVertexStatus);
    when(dagClient.getVertexStatus(eq(REDUCER_2), eq(COUNTER_OPTS))).thenReturn(reducerVertexStatus);

    DagSummaryCounters summaryCounters = DagSummaryCounters.fetch(
        dagClient, dag, Collections.singletonMap(REDUCER_2, reducerProgress));

    assertSame(counters, summaryCounters.vertexCounters(MAP_1));
    assertSame(counters, summaryCounters.vertexCounters(REDUCER_2));
    verify(dagClient, times(1)).getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_1), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_2), eq(COUNTER_OPTS));
    verifyNoMoreInteractions(dagClient);
  }

  @Test
  public void testFailedDagStatusDoesNotNpe() throws IOException, TezException {
    configureDagVertices();
    configureVertexCounters(new TezCounters());
    when(dagClient.getDagIdentifierString()).thenReturn("dag_failed_status");
    when(dagClient.getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS)))
        .thenThrow(new TezException("transient AM error fetching DAG counters"));

    TezJobMonitor monitor = new TezJobMonitor(session, Collections.emptyList(), dagClient, conf, dag,
        context, null, perfLogger);
    monitor.console = console;

    monitor.printSummary(true, createProgressMap());

    verify(dagClient).getDagIdentifierString();
    verify(dagClient, times(1)).getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_1), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_8), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_2), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_3), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_4), eq(COUNTER_OPTS));
    verifyNoMoreInteractions(dagClient);
  }

  @Test
  public void testFailedVertexStatusDoesNotNpe() throws IOException, TezException {
    configureDagVertices();
    TezCounters dagCounters = new TezCounters();
    TezCounters okCounters = new TezCounters();
    configureVertexCounters(okCounters);
    when(dagStatus.getDAGCounters()).thenReturn(dagCounters);
    when(dagClient.getDagIdentifierString()).thenReturn("dag_2");
    when(dagClient.getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS))).thenReturn(dagStatus);
    reset(mapVertexStatus);
    when(dagClient.getVertexStatus(eq(MAP_1), eq(COUNTER_OPTS)))
        .thenThrow(new TezException("transient AM error"));

    TezJobMonitor monitor = new TezJobMonitor(session, Collections.emptyList(), dagClient, conf, dag,
        context, dagCounters, perfLogger);
    monitor.console = console;

    monitor.printSummary(true, createProgressMap());

    verify(dagClient).getDagIdentifierString();
    verify(dagClient, times(1)).getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_1), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_8), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_2), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_3), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_4), eq(COUNTER_OPTS));
    verifyNoMoreInteractions(dagClient);
  }

  @Test
  public void testNullCountersDoNotNpe() throws IOException, TezException {
    configureVertexCounters(null);
    when(dagClient.getDagIdentifierString()).thenReturn("dag_3");
    when(dagClient.getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS))).thenReturn(null);

    TezJobMonitor monitor = new TezJobMonitor(session, Collections.emptyList(), dagClient, conf, dag,
        context, null, perfLogger);
    monitor.console = console;

    monitor.printSummary(true, createProgressMap());

    verify(dagClient).getDagIdentifierString();
    verify(dagClient, times(1)).getDAGStatus(EnumSet.of(StatusGetOpts.GET_COUNTERS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_1), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(MAP_8), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_2), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_3), eq(COUNTER_OPTS));
    verify(dagClient, times(1)).getVertexStatus(eq(REDUCER_4), eq(COUNTER_OPTS));
    verifyNoMoreInteractions(dagClient);
  }
}
