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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;
import org.apache.hadoop.hive.metastore.parser.PartFilterParser;
import org.apache.hadoop.hive.metastore.utils.JavaUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy.clientEvalRequired;

/**
 * Utility functions for working with partition filter expressions.
 *
 * <p>Classification, admission, and client-eval errors live in {@link PartitionExprRequestPolicy}. This class
 * prepares filters for store pushdown and chooses the {@link PartitionExpressionProxy} implementation.
 */
public class PartFilterExprUtil {
  private static final Logger LOG = LoggerFactory.getLogger(PartFilterExprUtil.class.getName());

  /** Re-exported for clients (for example HS2) that match on the Metastore client-eval error prefix. */
  public static final String CLIENT_EVAL_PREFIX = PartitionExprRequestPolicy.CLIENT_EVAL_PREFIX;

  public static final String PARTITION_NAMES = ", __PARTITION_NAMES__: ";

  /**
   * Makes the expression tree out of the expression of a legacy client.
   */
  public static ExpressionTree makeExpressionTree(PartitionExpressionProxy expressionProxy,
      byte[] expr, String defaultPartitionName, Configuration conf) throws MetaException {
    String filter;
    try {
      filter = expressionProxy.convertExprToFilter(expr, defaultPartitionName,
          conf.getBoolean(MetastoreConf.ConfVars.DECODE_FILTER_EXPRESSION_TO_STRING.getVarname(), false));
    } catch (MetaException ex) {
      throw clientEvalRequired(ex.getMessage());
    }

    return makeExpressionTree(filter);
  }

  /**
   * Creates the proxy used to evaluate expressions. This is here to prevent circular
   * dependency - ql -&gt; metastore client &lt;-&gt; metastore server -&gt; ql. If server and
   * client are split, this can be removed.
   */
  public static PartitionExpressionProxy createExpressionProxy(Configuration conf) {
    return createProxy(MetastoreConf.getVar(conf, ConfVars.EXPRESSION_PROXY_CLASS));
  }

  private static final String LEGACY_EXPRESSION_PROXY_CLASS =
      "org.apache.hadoop.hive.ql.optimizer.ppr.PartitionExpressionForMetastore";

  public static PartitionExpressionProxy createLegacyExpressionProxy() {
    return createProxy(LEGACY_EXPRESSION_PROXY_CLASS);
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
        return new DefaultPartitionExpressionProxy();
      }
      LOG.error("Error loading PartitionExpressionProxy", e);
      throw new RuntimeException("Error loading PartitionExpressionProxy: " + e.getMessage());
    }
  }

  private static ExpressionTree makeExpressionTree(String filter) throws MetaException {
    if (filter == null || filter.isEmpty()) {
      return ExpressionTree.EMPTY_TREE;
    }
    LOG.debug("Filter specified is " + filter);
    ExpressionTree tree = null;
    try {
      tree = parseFilterTree(filter);
    } catch (MetaException ex) {
      LOG.info("Unable to make the expression tree from expression string ["
          + filter + "]" + ex.getMessage());
    }
    return tree;
  }

  public static ExpressionTree parseFilterTree(String filter) throws MetaException {
    return PartFilterParser.parseFilter(filter);
  }

  public static String decodeFilter(byte[] expr) {
    return new String(expr, StandardCharsets.UTF_8);
  }
}
