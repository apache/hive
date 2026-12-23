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
import java.util.Base64;
import java.util.List;

import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.FileMetadataExprType;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesRequest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.handler.PartitionExprRequestPolicy;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument;

/**
 * The {@link PartitionExpressionProxy} for partition filters that clients send as plain text (UTF-8), including when
 * the metastore runs without {@code ql} on the classpath. It never deserializes anything. The filter is only parsed
 * and pushed down to the database, see
 * {@link PartFilterExprUtil}. Evaluating a filter in the JVM is not supported, the client is asked to do it
 * instead, by an error whose message starts with {@link PartitionExprRequestPolicy#CLIENT_EVAL_PREFIX}.
 */
public class DefaultPartitionExpressionProxy implements PartitionExpressionProxy {

  @Override
  public String convertExprToFilter(byte[] exprBytes, String defaultPartitionName, boolean decodeFilterExpToStr)
      throws MetaException {
    return PartFilterExprUtil.decodeFilter(exprBytes);
  }

  @Override
  public boolean filterPartitionsByExpr(List<FieldSchema> partColumns, byte[] expr, String defaultPartitionName,
      List<String> partitionNames) throws MetaException {
    // Attaching the partition names together with the MetaException
    GetPartitionsByNamesRequest request = new GetPartitionsByNamesRequest("dummy", "dummy");
    request.setNames(partitionNames);
    byte[] messages = MetaStoreUtils.encode(request);
    String encodedMessage = null;
    if (messages != null) {
      String utf8Msg = new String(messages, StandardCharsets.UTF_8);
      encodedMessage = Base64.getEncoder().encodeToString(utf8Msg.getBytes(StandardCharsets.UTF_8));
    }
    throw PartitionExprRequestPolicy.clientEvalRequired(PartitionExprRequestPolicy.PUSH_DOWN_FAILED_DETAIL
        + (encodedMessage != null ? (PartFilterExprUtil.PARTITION_NAMES + encodedMessage) : ""));
  }

  @Override
  public FileMetadataExprType getMetadataType(String inputFormat) {
    throw new UnsupportedOperationException();
  }

  @Override
  public FileFormatProxy getFileFormatProxy(FileMetadataExprType type) {
    throw new UnsupportedOperationException();
  }

  @Override
  public SearchArgument createSarg(byte[] expr) {
    throw new UnsupportedOperationException();
  }
}
