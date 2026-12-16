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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.DefaultPartitionExpressionProxy;
import org.apache.hadoop.hive.metastore.HMSHandler;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.PartitionExpressionProxy;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.client.builder.GetPartitionsArgs;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.hadoop.hive.metastore.directsql.SqlFilterForPushDown;
import org.apache.hadoop.hive.metastore.metastore.FilterForPushDown;
import org.apache.hadoop.hive.metastore.metastore.JdoFilterForPushDown;
import org.apache.hadoop.hive.metastore.metrics.Metrics;
import org.apache.hadoop.hive.metastore.metrics.MetricsConstants;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;
import org.apache.hadoop.hive.metastore.utils.JavaUtils;
import org.apache.hadoop.hive.metastore.utils.SecurityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.hadoop.hive.metastore.PartFilterExprUtil.createLegacyExpressionProxy;
import static org.apache.hadoop.hive.metastore.PartFilterExprUtil.decodeFilter;
import static org.apache.hadoop.hive.metastore.PartFilterExprUtil.makeExpressionTree;
import static org.apache.hadoop.hive.metastore.PartFilterExprUtil.parseFilterTree;
import static org.apache.hadoop.hive.metastore.handler.BaseHandler.logAuditEvent;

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
  /**
   * Prefix of the message of the error that tells a client that the Metastore did not evaluate the expression and
   * the client has to prune the partitions itself. See {@link #clientEvalRequired(String)}.
   */
  public static final String CLIENT_EVAL_PREFIX = "PARTITION_EXPR_CLIENT_EVAL: ";

  // values of metastore.expression.proxy that were already reported as ignored
  private static final Set<String> REPORTED_PROXY_VALUES = ConcurrentHashMap.newKeySet();

  private PartitionExprRequestPolicy() {
  }

  /** How a partition filter sent by a client is going to be decoded. */
  public enum ExprKind {
    /** There is no filter, all partitions are requested. */
    NO_FILTER,
    /** The filter is a UTF-8 expression. The client prunes when the Metastore cannot push it down. */
    STRING,
    /** A plain-text filter from get_partitions_by_filter. The Metastore must apply it. */
    FILTER,
    /** The filter is a serialized object, sent by a legacy client. */
    LEGACY
  }

  /**
   * Result of classifying and parsing a filter once for a store request.
   */
  public record PreparedFilter(ExprKind kind, ExpressionTree tree, PartitionExpressionProxy expressionProxy) {
    private static final PreparedFilter NONE = new PreparedFilter(ExprKind.NO_FILTER, ExpressionTree.EMPTY_TREE,
        new DefaultPartitionExpressionProxy() {
          @Override
          public boolean filterPartitionsByExpr(List<FieldSchema> partColumns, byte[] expr, String defaultPartitionName,
              List<String> partitionNames) throws MetaException {
            return false;
          }
    });

    /** No partition filter was sent. Skip JVM pruning and apply the requested maximum. */
    public boolean isEmpty() {
      return kind == ExprKind.NO_FILTER;
    }

    public boolean isLegacy() {
      return kind == ExprKind.LEGACY;
    }

    public boolean isEmptyOrLegacy() {
      return isEmpty() || isLegacy();
    }

    public static PreparedFilter none() {
      return NONE;
    }

    /** A plain-text filter string. An empty string is no filter. */
    public static PreparedFilter fromFilterString(String filter) throws MetaException {
      if (filter == null || filter.isEmpty()) {
        return none();
      }
      return new PreparedFilter(ExprKind.FILTER, parseFilterTree(filter), new DefaultPartitionExpressionProxy());
    }

    @SuppressWarnings("rawtypes")
    public List<FilterForPushDown> eval(Table table,
        GetPartitionsArgs args, Configuration configuration,
        boolean allowSql, boolean allowJdo) throws MetaException {
      List<FilterForPushDown> filters = new ArrayList<>();
      if (allowSql) {
        filters.add(SqlFilterForPushDown.eval(table, this, args.getDefaultPartName(), configuration));
      }
      if (allowJdo) {
        filters.add(JdoFilterForPushDown.eval(table, this, configuration));
      }
      if (filters.isEmpty()) {
        throw new MetaException("Neither direct sql nor jdo is allowed");
      }

      if (filters.stream().anyMatch(FilterForPushDown::canPushDown)) {
        return filters;
      }
      if (kind() == ExprKind.STRING) {
        // The client of an expression request can list the names and prune them.
        throw clientEvalRequired(PUSH_DOWN_FAILED_DETAIL);
      }
      if (kind() == ExprKind.FILTER) {
        // A filter-string request has no client prune. Report why the engines rejected it.
        throw new MetaException(pushDownFailure(filters));
      }
      // legacy
      return filters;
    }

    private static String pushDownFailure(List<FilterForPushDown> filters) {
      StringBuilder errorMessage = new StringBuilder();
      for (FilterForPushDown filter : filters) {
        if (!filter.canPushDown() && StringUtils.isNotEmpty(filter.getError())) {
          if (!errorMessage.isEmpty()) {
            errorMessage.append("; ");
          }
          errorMessage.append(filter.getName() + ": " + filter.getError());
        }
      }
      return StringUtils.isNotEmpty(errorMessage) ? errorMessage.toString() :
          PUSH_DOWN_FAILED_DETAIL;
    }
  }

  /**
   * Tells how the expression of a request is encoded.
   * @param api the Thrift API, for the audit of a serialized expression
   * @param table the table, for the audit of a serialized expression
   */
  public static PreparedFilter prepareFilter(Configuration configuration,
      GetPartitionsArgs args, String api, TableName table) throws MetaException {
    byte[] expr = args.getExpr();
    if (isEmptyExpr(expr)) {
      return PreparedFilter.none();
    }
    
    String defaultPartName = StringUtils.isEmpty(args.getDefaultPartName()) ?
        MetastoreConf.getVar(configuration, MetastoreConf.ConfVars.DEFAULTPARTITIONNAME) : args.getDefaultPartName();

    inc(MetricsConstants.EXPR_REQ_TOTAL_COUNT);
    // exprIsUtf8 is set by current clients.
    if (Boolean.TRUE.equals(args.exprIsUtf8())) {
      ExpressionTree expressionTree = tryParseFilter(expr);
      if (expressionTree != null) {
        return new PreparedFilter(ExprKind.STRING, expressionTree, new DefaultPartitionExpressionProxy());
      }
      // @TODO Attach partition names to the exception so client can prune them directly without an extra ask
      throw clientEvalRequired("The partition filter cannot be pushed down: " + decodeFilter(expr));
    }

    // Older HS2 MSCK repair drops partitions with a UTF-8
    // filter such as (p1='a' AND p2='b') and does not set the field, because it did not exist.
    // Those bytes are parsed. Anything that is not a valid filter stays a serialized expression.
    ExpressionTree expressionTree = tryParseFilter(expr);
    boolean allowed = isLegacyAllowed(configuration);
    if (expressionTree != null) {
      return new PreparedFilter(ExprKind.STRING, expressionTree, new DefaultPartitionExpressionProxy());
    }
    // Audited before deserializing, so that payloads which fail to deserialize are audited too
    auditLegacyExpr(api, table, allowed);
    if (!allowed) {
      inc(MetricsConstants.EXPR_REQ_LEGACY_REJECTED);
      throw denyLegacy();
    }
    inc(MetricsConstants.EXPR_REQ_LEGACY_CLIENT);
    PartitionExpressionProxy expressionProxy = createLegacyExpressionProxy();
    // Try to turn the serialized expression into a filter the database can compile. A failure here
    // is not a reason to ask the client to prune: the legacy proxy can still evaluate the bytes
    // while listing partition names.
    ExpressionTree parsed = makeExpressionTree(expressionProxy, expr, defaultPartName, configuration);
    return new PreparedFilter(ExprKind.LEGACY, parsed, expressionProxy);
  }

  /** Message when a plain-text filter parsed but cannot be pushed down or JVM-pruned in the Metastore. */
  public static final String PUSH_DOWN_FAILED_DETAIL =
      "The partition filter cannot be pushed down to the Metastore database";

  /**
   * Builds the error that tells a client that the Metastore did not evaluate the expression, and that the
   * client has to list the partition names and evaluate the expression on its own. It is an
   * IMetaStoreClient.IncompatibleMetastoreException, whose message starts with {@link #CLIENT_EVAL_PREFIX}.
   */
  public static MetaException clientEvalRequired(String detail) {
    // TODO MS-SPLIT - for now we have construct this by reflection because IMetaStoreClient
    // can't be moved until after HiveMetaStore is moved, which can't be moved until this is moved.
    try {
      Class<? extends MetaException> exClass = JavaUtils.getClass(
          "org.apache.hadoop.hive.metastore.IMetaStoreClient$IncompatibleMetastoreException",
          MetaException.class);
      return JavaUtils.newInstance(exClass, new Class<?>[]{String.class},
          new Object[]{CLIENT_EVAL_PREFIX + detail});
    } catch (MetaException e) {
      // the client classes are not available, the prefix still tells the client what to do
      return new MetaException(CLIENT_EVAL_PREFIX + detail);
    }
  }

  /**
   * Builds the error for a serialized expression that this Metastore does not accept.
   */
  public static MetaException denyLegacy() {
    return clientEvalRequired("Serialized expressions are not accepted by this Metastore, "
        + "send a plain-text filter (exprIsUtf8) or list the partition names and filter them in the client; "
        + "see " + ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED.getVarname());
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
    if (isLegacyAllowed(conf)) {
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
          isLegacyAllowed(conf));
    }
  }

  private static ExpressionTree tryParseFilter(byte[] expr) {
    try {
      return parseFilterTree(decodeFilter(expr));
    } catch (MetaException e) {
      return null;
    }
  }

  /**
   * Records that the Metastore answered a request, so the client did not have to evaluate the expression.
   */
  public static void succeeded(ExprKind kind) {
    if (kind != ExprKind.NO_FILTER) {
      inc(MetricsConstants.EXPR_REQ_SUC_COUNT);
    }
  }

  private static void auditLegacyExpr(String api, TableName table, boolean accepted) {
    logAuditEvent("partition_expr_legacy api=" + api + " table=" + table + " accepted=" + accepted);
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
          client, api, accepted ? "accepted" : "refused", ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED.getVarname());
    }
  }

  private static void inc(String name) {
    counter(name).inc();
  }

  private static com.codahale.metrics.Counter counter(String name) {
    return Metrics.getOrCreateCounter(name);
  }

  /** @return whether serialized expressions of legacy clients are accepted. */
  public static boolean isLegacyAllowed(Configuration conf) {
    return MetastoreConf.getBoolVar(conf, ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED);
  }

  public static boolean isEmptyExpr(byte[] expr) {
    return expr == null || expr.length == 0 || (expr.length == 1 && expr[0] == -1);
  }
}
