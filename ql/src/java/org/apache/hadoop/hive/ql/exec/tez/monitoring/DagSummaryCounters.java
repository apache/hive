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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

import org.apache.tez.common.counters.TezCounters;
import org.apache.tez.dag.api.DAG;
import org.apache.tez.dag.api.TezException;
import org.apache.tez.dag.api.Vertex;
import org.apache.tez.dag.api.client.DAGClient;
import org.apache.tez.dag.api.client.DAGStatus;
import org.apache.tez.dag.api.client.Progress;
import org.apache.tez.dag.api.client.StatusGetOpts;
import org.apache.tez.dag.api.client.VertexStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Holds DAG and vertex counters fetched once from the Tez AM at the start of summary printing so
 * summary tables reuse them without repeating AM RPCs.
 */
record DagSummaryCounters(TezCounters dagCounters, Map<String, TezCounters> vertexCountersByName) {

  private static final Logger LOG = LoggerFactory.getLogger(DagSummaryCounters.class);
  private static final Set<StatusGetOpts> COUNTER_OPTIONS = EnumSet.of(StatusGetOpts.GET_COUNTERS);

  @FunctionalInterface
  private interface CounterSupplier {
    TezCounters get() throws IOException, TezException;
  }

  // Ensures the vertex counter map is always non-null and unmodifiable.
  DagSummaryCounters {
    vertexCountersByName =
        vertexCountersByName == null ? Map.of() : Map.copyOf(vertexCountersByName);
  }

  /**
   * Fetches DAG counters and per-vertex counters for vertices in {@code progressMap} and their
   * upstream input vertices.
   */
  static DagSummaryCounters fetch(DAGClient dagClient, DAG dag, Map<String, Progress> progressMap) {
    Objects.requireNonNull(dagClient, "dagClient cannot be null");
    TezCounters dagCounters =
        fetchCounters(
            () -> {
              DAGStatus status = dagClient.getDAGStatus(COUNTER_OPTIONS);
              return status != null ? status.getDAGCounters() : null;
            },
            null);

    Set<String> vertexNames = collectVertexNames(dag, progressMap);
    Map<String, TezCounters> vertexCounters = HashMap.newHashMap(vertexNames.size());
    for (String vertexName : vertexNames) {
      TezCounters counters =
          fetchCounters(
              () -> {
                VertexStatus status = dagClient.getVertexStatus(vertexName, COUNTER_OPTIONS);
                return status != null ? status.getVertexCounters() : null;
              },
              vertexName);
      if (counters != null) {
        vertexCounters.put(vertexName, counters);
      }
    }
    return new DagSummaryCounters(dagCounters, vertexCounters);
  }

  TezCounters vertexCounters(String vertexName) {
    return vertexCountersByName.get(vertexName);
  }

  // Returns vertices from progressMap and their upstream input vertices.
  private static Set<String> collectVertexNames(DAG dag, Map<String, Progress> progressMap) {
    if (progressMap == null || progressMap.isEmpty()) {
      return Set.of();
    }
    Set<String> vertexNames = new TreeSet<>();
    for (String vertexName : progressMap.keySet()) {
      if (vertexName == null) {
        continue;
      }
      vertexNames.add(vertexName);
      addInputVertices(dag, vertexName, vertexNames);
    }
    return vertexNames;
  }

  // Adds the input vertices of vertexName, if any.
  private static void addInputVertices(DAG dag, String vertexName, Set<String> vertexNames) {
    Vertex vertex = dag != null ? dag.getVertex(vertexName) : null;
    if (vertex == null || vertex.getInputVertices() == null) {
      return;
    }
    for (Vertex input : vertex.getInputVertices()) {
      if (input != null && input.getName() != null) {
        vertexNames.add(input.getName());
      }
    }
  }

  // Fetches DAG counters (when vertexName is null) or vertex counters.
  private static TezCounters fetchCounters(CounterSupplier counterSupplier, String vertexName) {
    try {
      return counterSupplier.get();
    } catch (IOException | TezException e) {
      // Summary printing is the best effort and should not fail the query.
      if (vertexName == null) {
        LOG.debug("Failed to fetch DAG counters for summary printing", e);
      } else {
        LOG.debug("Failed to fetch vertex counters for {}", vertexName, e);
      }
      return null;
    }
  }
}
