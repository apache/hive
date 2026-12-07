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

package org.apache.hadoop.hive.metastore;

import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;
import org.apache.hadoop.hive.metastore.parser.PartFilterParser;
import org.apache.hadoop.hive.metastore.utils.JavaUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility functions for working with partition filter expressions.
 *
 * <p>A client sends a partition filter either as a UTF-8 string (exprIsUtf8 is true), which is only ever
 * parsed, or, for legacy clients, as a serialized expression object graph (exprIsUtf8 is unset or false).
 * The latter is only decoded if {@link ConfVars#PARTITION_FILTER_ALLOW_SERIALIZED} is on, see {@link #classify}.
 * Which {@link PartitionExpressionProxy} handles a request is decided here, never by the client.
 */
public class PartFilterExprUtil {
  private static final Logger LOG = LoggerFactory.getLogger(PartFilterExprUtil.class.getName());

  /**
   * Prefix of the message of the error that tells a client that the Metastore did not evaluate the expression and
   * the client has to prune the partitions itself. See {@link #clientEvalRequired(String)}.
   */
  public static final String CLIENT_EVAL_PREFIX = "PARTITION_EXPR_CLIENT_EVAL: ";

  /** How a partition filter sent by a client is going to be decoded. */
  public enum ExprKind {
    /** There is no filter, all partitions are requested. */
    NO_FILTER,
    /** The filter is a UTF-8 string, the Metastore only parses it. */
    STRING,
    /** The filter is a serialized object, sent by a legacy client. */
    LEGACY
  }

  private static final StringPartitionExpressionProxy STRING_PROXY = new StringPartitionExpressionProxy();

  /**
   * Tells how the expression of a request is encoded.
   * @param expr the expression bytes sent by the client
   * @param exprIsUtf8 the exprIsUtf8 field of the request, null if the client did not set it
   */
  public static ExprKind classify(byte[] expr, Boolean exprIsUtf8) {
    if (expr == null || expr.length == 0 || (expr.length == 1 && expr[0] == -1)) {
      return ExprKind.NO_FILTER;
    }
    return Boolean.TRUE.equals(exprIsUtf8) ? ExprKind.STRING : ExprKind.LEGACY;
  }

  /** @return whether serialized expressions of legacy clients are accepted. */
  public static boolean isLegacyAllowed(Configuration conf) {
    return MetastoreConf.getBoolVar(conf, ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED);
  }

  /**
   * Gets the proxy that has to handle the expression. A serialized expression is never handed to anything unless
   * the operator allows it.
   * @param conf Metastore configuration.
   * @param expr the expression bytes sent by the client.
   * @param exprIsUtf8 the exprIsUtf8 field of the request, null if the client did not set it.
   * @param legacyProxy supplier of the proxy for serialized expressions, only asked for if one is needed.
   * @throws MetaException the error that asks the client to evaluate the expression, if the expression cannot be
   *         handled here.
   */
  public static PartitionExpressionProxy getProxy(Configuration conf, byte[] expr, Boolean exprIsUtf8,
      Supplier<PartitionExpressionProxy> legacyProxy) throws MetaException {
    switch (classify(expr, exprIsUtf8)) {
    case STRING:
      return STRING_PROXY;
    case LEGACY:
      if (!isLegacyAllowed(conf)) {
        throw legacyRejected();
      }
      return legacyProxy.get();
    default:
      return STRING_PROXY;
    }
  }

  /**
   * Builds the error for a serialized expression that this Metastore does not accept.
   */
  public static MetaException legacyRejected() {
    return clientEvalRequired("serialized partition expressions are not accepted by this Metastore, "
        + "send a plain-text filter (exprIsUtf8) or list the partition names and filter them in the client; "
        + "see " + ConfVars.PARTITION_FILTER_ALLOW_SERIALIZED.getVarname());
  }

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
   * Makes the expression tree for pushdown out of the expression sent by a client.
   * @param expressionProxy the proxy chosen by {@link #getProxy}
   * @param expr the expression bytes sent by the client
   * @param exprIsUtf8 the exprIsUtf8 field of the request, null if the client did not set it
   * @param defaultPartitionName name of the default partition
   * @param conf Metastore configuration
   * @return the tree. For a legacy expression it is null if the filter cannot be parsed, so that the caller can
   *         still evaluate it in the JVM. A plain-text filter that cannot be parsed is an error, the client has to
   *         evaluate it.
   * @throws MetaException if the expression is invalid, or the client has to evaluate it.
   */
  public static ExpressionTree makeExpressionTree(PartitionExpressionProxy expressionProxy,
      byte[] expr, Boolean exprIsUtf8, String defaultPartitionName, Configuration conf) throws MetaException {
    // We will try pushdown first, so make the filter. This will also validate the expression,
    // if serialization fails we will throw incompatible metastore error to the client.
    String filter;
    try {
      filter = expressionProxy.convertExprToFilter(expr, defaultPartitionName,
          conf.getBoolean(MetastoreConf.ConfVars.DECODE_FILTER_EXPRESSION_TO_STRING.getVarname(), false));
    } catch (MetaException ex) {
      throw clientEvalRequired(ex.getMessage());
    }

    // Make a tree out of the filter.
    // TODO: this is all pretty ugly. The only reason we need all these transformations
    //       is to maintain support for simple filters for HCat users that query metastore.
    //       If forcing everyone to use thick client is out of the question, maybe we could
    //       parse the filter into standard hive expressions and not all this separate tree
    //       Filter.g stuff. That way this method and ...ByFilter would just be merged.
    ExpressionTree tree = makeExpressionTree(filter);
    if (tree == null && classify(expr, exprIsUtf8) == ExprKind.STRING) {
      throw clientEvalRequired("the partition filter cannot be pushed down: " + filter);
    }
    return tree;
  }

  /**
   * Makes the expression tree out of the expression of a legacy client.
   */
  public static ExpressionTree makeExpressionTree(PartitionExpressionProxy expressionProxy,
      byte[] expr, String defaultPartitionName, Configuration conf) throws MetaException {
    return makeExpressionTree(expressionProxy, expr, null, defaultPartitionName, conf);
  }

  /**
   * Creates the proxy used to evaluate expressions. This is here to prevent circular
   * dependency - ql -&gt; metastore client &lt;-&gt; metastore server -&gt; ql. If server and
   * client are split, this can be removed.
   * @param conf Configuration.
   * @return The partition expression proxy.
   */
  public static PartitionExpressionProxy createExpressionProxy(Configuration conf) {
    return createProxy(MetastoreConf.getVar(conf, ConfVars.EXPRESSION_PROXY_CLASS));
  }

  /**
   * Class that handles serialized expressions sent by legacy clients. It is fixed in code; a client cannot choose it.
   */
  private static final String LEGACY_EXPRESSION_PROXY_CLASS =
      "org.apache.hadoop.hive.ql.optimizer.ppr.PartitionExpressionForMetastore";

  /**
   * Creates the proxy that handles serialized expressions sent by legacy clients.
   * @return The partition expression proxy.
   */
  public static PartitionExpressionProxy createLegacyExpressionProxy() {
    return createProxy(LEGACY_EXPRESSION_PROXY_CLASS);
  }

  /** Canonical class name of the HS2 proxy that evaluates serialized partition filters locally. */
  public static String getLegacyExpressionProxyClassName() {
    return LEGACY_EXPRESSION_PROXY_CLASS;
  }

  private static PartitionExpressionProxy createProxy(String className) {
    try {
      @SuppressWarnings("unchecked")
      Class<? extends PartitionExpressionProxy> clazz =
          JavaUtils.getClass(className, PartitionExpressionProxy.class);
      return JavaUtils.newInstance(
          clazz, new Class<?>[0], new Object[0]);
    } catch (MetaException e) {
      if (e.getMessage().matches(".* class not found")) {
        // TODO MS-SPLIT For now if we cannot load the default PartitionExpressionForMetastore
        // class (since it's from ql) load the DefaultPartitionExpressionProxy, which just throws
        // UnsupportedOperationExceptions.  This allows existing Hive instances to work but also
        // allows us to instantiate the metastore stand alone for testing.  Not sure if this is
        // the best long term solution.
        return new DefaultPartitionExpressionProxy();
      }
      LOG.error("Error loading PartitionExpressionProxy", e);
      throw new RuntimeException("Error loading PartitionExpressionProxy: " + e.getMessage());
    }
  }

  /**
   * Makes expression tree out of expr.
   * @param filter Filter.
   * @return Expression tree. Null if there was an error.
   */
  private static ExpressionTree makeExpressionTree(String filter) throws MetaException {
    // TODO: ExprNodeDesc is an expression tree, we could just use that and be rid of Filter.g.
    if (filter == null || filter.isEmpty()) {
      return ExpressionTree.EMPTY_TREE;
    }
    LOG.debug("Filter specified is " + filter);
    ExpressionTree tree = null;
    try {
      tree = parseFilterTree(filter);
    } catch (MetaException ex) {
      LOG.info("Unable to make the expression tree from expression string ["
          + filter + "]" + ex.getMessage()); // Don't log the stack, this is normal.
    }
    return tree;
  }

  public static ExpressionTree parseFilterTree(String filter) throws MetaException {
    return PartFilterParser.parseFilter(filter);
  }

  /**
   * Decodes a plain-text partition filter.
   */
  static String decodeFilter(byte[] expr) {
    return new String(expr, StandardCharsets.UTF_8);
  }
}
