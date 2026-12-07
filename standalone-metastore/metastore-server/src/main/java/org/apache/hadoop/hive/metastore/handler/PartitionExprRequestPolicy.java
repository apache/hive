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
package org.apache.hadoop.hive.metastore.handler;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HMSHandler;
import org.apache.hadoop.hive.metastore.PartFilterExprUtil;
import org.apache.hadoop.hive.metastore.PartFilterExprUtil.ExprKind;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.hadoop.hive.metastore.metrics.Metrics;
import org.apache.hadoop.hive.metastore.metrics.MetricsConstants;
import org.apache.hadoop.hive.metastore.utils.SecurityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decides what happens to a request that prunes partitions by an expression, before anything of the
 * expression is decoded: get_partitions_by_expr, get_partitions_spec_by_expr, get_partition_names_req
 * and drop_partitions_req.
 *
 * <ul>
 *   <li>A request is "legacy" when the client does not say that the expression is a plain-text filter
 *   (exprIsUtf8), so it carries a serialized object. Such a request is refused unless
 *   {@link ConfVars#PARTITION_FILTER_ALLOW_SERIALIZED} is true. It is counted, and audited whether it is
 *   accepted or not.</li>
 *   <li>The counters tell an operator how many requests still come from legacy clients, to decide when the
 *   property can be turned off.</li>
 * </ul>
 * Requests without a filter are not counted. The payload of a request is never logged.
 */
public final class PartitionExprRequestPolicy {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionExprRequestPolicy.class);
  private static final long WARN_INTERVAL_MS = TimeUnit.MINUTES.toMillis(10);
  private static final int MAX_TRACKED_CLIENTS = 10_000;
  // legacy client -> the last time that a warning was logged for it
  private static final ConcurrentMap<String, Long> LAST_WARNED = new ConcurrentHashMap<>();

  // values of metastore.expression.proxy that were already reported as ignored
  private static final Set<String> REPORTED_PROXY_VALUES = ConcurrentHashMap.newKeySet();

  private PartitionExprRequestPolicy() {
  }

  /**
   * To call when the Metastore starts, after the metrics are initialized. Makes the counters visible from the
   * start and tells in the log how partition expressions are going to be handled.
   */
  public static void init(Configuration conf) {
    counter(MetricsConstants.EXPR_REQ_TOTAL_COUNT);
    counter(MetricsConstants.EXPR_REQ_SUC_COUNT);
    counter(MetricsConstants.EXPR_REQ_LEGACY_CLIENT);
    counter(MetricsConstants.EXPR_REQ_LEGACY_REJECTED);
    counter(MetricsConstants.EXPR_REQ_NAMES_COUNT);
    if (PartFilterExprUtil.isLegacyAllowed(conf)) {
      LOG.warn("{} is true: serialized partition expressions of legacy clients are accepted. They are unsafe and "
              + "deprecated, watch the {} and {} metrics and turn this off once the legacy clients are upgraded.",
          ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED.getVarname(), MetricsConstants.EXPR_REQ_LEGACY_CLIENT,
          MetricsConstants.EXPR_REQ_TOTAL_COUNT);
    } else {
      LOG.info("{} is false: serialized partition expressions are refused.",
          ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED.getVarname());
    }
    String proxy = MetastoreConf.getVar(conf, ConfVars.EXPRESSION_PROXY_CLASS);
    if (proxy != null && !proxy.equals(ConfVars.EXPRESSION_PROXY_CLASS.getDefaultVal())) {
      warnExpressionProxyIgnored(conf, proxy, false);
    }
  }

  /**
   * Tells in the log that {@link ConfVars#EXPRESSION_PROXY_CLASS} does not decide how partition expressions are
   * handled, only once for a value.
   * @param conf Metastore configuration
   * @param value the value of the property
   * @param fromClient whether a client tried to set it with setMetaConf
   */
  public static void warnExpressionProxyIgnored(Configuration conf, String value, boolean fromClient) {
    if (REPORTED_PROXY_VALUES.add(value + fromClient)) {
      LOG.warn("{}={}{} is ignored for partition expressions. Plain-text filters are parsed and pushed down, and "
              + "serialized expressions of legacy clients are only handled when {} is true (currently {}).",
          ConfVars.EXPRESSION_PROXY_CLASS.getVarname(), value, fromClient ? ", set by a client," : "",
          ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED.getVarname(),
          PartFilterExprUtil.isLegacyAllowed(conf));
    }
  }

  /**
   * Admits a request, or refuses it.
   * @param conf Metastore configuration
   * @param api the name of the API that was called
   * @param table the table the request is for
   * @param expr the expression sent by the client
   * @param exprIsUtf8 the exprIsUtf8 field sent by the client, null if the client did not send it
   * @return how the expression is encoded, to pass to {@link #succeeded}
   * @throws MetaException the error that asks the client to evaluate the filter if the request is refused
   */
  public static ExprKind admit(Configuration conf, String api, TableName table, byte[] expr, Boolean exprIsUtf8)
      throws MetaException {
    ExprKind kind = PartFilterExprUtil.classify(expr, exprIsUtf8);
    if (kind == ExprKind.NO_FILTER) {
      return kind;
    }
    inc(MetricsConstants.EXPR_REQ_TOTAL_COUNT);
    if (kind == ExprKind.LEGACY) {
      inc(MetricsConstants.EXPR_REQ_LEGACY_CLIENT);
      boolean allowed = PartFilterExprUtil.isLegacyAllowed(conf);
      audit(api, table, allowed);
      if (!allowed) {
        inc(MetricsConstants.EXPR_REQ_LEGACY_REJECTED);
        throw PartFilterExprUtil.legacyRejected();
      }
    }
    return kind;
  }

  /**
   * Records that the Metastore answered a request, so the client did not have to evaluate the expression.
   * @param kind what {@link #admit} returned
   */
  public static void succeeded(ExprKind kind) {
    if (kind != ExprKind.NO_FILTER) {
      inc(MetricsConstants.EXPR_REQ_SUC_COUNT);
    }
  }

  private static void audit(String api, TableName table, boolean allowed) {
    try {
      BaseHandler.logAuditEvent("partition_expr_legacy api=" + api + " table=" + table + " allowed=" + allowed);
      warnOnce(api, allowed);
    } catch (RuntimeException e) {
      // auditing must not fail the request
      LOG.debug("Failed to audit a legacy partition expression request", e);
    }
  }

  private static void warnOnce(String api, boolean allowed) {
    String client;
    try {
      client = SecurityUtils.getUGI().getUserName() + "@" + HMSHandler.getIPAddress();
    } catch (Exception e) {
      client = "unknown";
    }
    long now = System.currentTimeMillis();
    if (LAST_WARNED.size() > MAX_TRACKED_CLIENTS) {
      LAST_WARNED.clear();
    }
    Long last = LAST_WARNED.get(client);
    if (last == null || now - last > WARN_INTERVAL_MS) {
      LAST_WARNED.put(client, now);
      LOG.warn("Legacy client {} sent a serialized partition expression to {}, which is {}. Serialized expressions "
              + "are deprecated and unsafe, the client should be upgraded. They are controlled by {}.",
          client, api, allowed ? "accepted" : "refused", ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED.getVarname());
    }
  }

  private static void inc(String name) {
    try {
      counter(name).inc();
    } catch (RuntimeException e) {
      // metrics must not fail the request
      LOG.debug("Failed to update the metric {}", name, e);
    }
  }

  private static com.codahale.metrics.Counter counter(String name) {
    return Metrics.getOrCreateCounter(name);
  }
}
