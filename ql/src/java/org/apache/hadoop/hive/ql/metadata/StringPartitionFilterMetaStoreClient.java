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
package org.apache.hadoop.hive.ql.metadata;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.PartFilterExprUtil;
import org.apache.hadoop.hive.metastore.PartitionDropOptions;
import org.apache.hadoop.hive.metastore.Warehouse;
import org.apache.hadoop.hive.metastore.api.DropPartitionsExpr;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesRequest;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionListComposingSpec;
import org.apache.hadoop.hive.metastore.api.PartitionSpec;
import org.apache.hadoop.hive.metastore.api.PartitionsByExprRequest;
import org.apache.hadoop.hive.metastore.api.RequestPartsSpec;
import org.apache.hadoop.hive.metastore.client.MetaStoreClientWrapper;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.apache.hadoop.hive.ql.optimizer.ppr.PartitionExpressionForMetastore;
import org.apache.hadoop.hive.ql.optimizer.ppr.PartitionPruner;
import org.apache.hadoop.hive.ql.parse.SemanticException;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeDescUtils;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * HS2 wrapper on {@link Hive#getMSC()}: UTF-8 partition filters and local pruning on
 * {@link IMetaStoreClient.IncompatibleMetastoreException}. Sits below {@link SessionHiveMetaStoreClient}, which
 * handles temp-table partition filters locally from serialized expressions.
 */
public class StringPartitionFilterMetaStoreClient extends MetaStoreClientWrapper {

  private static final Logger LOG = LoggerFactory.getLogger(StringPartitionFilterMetaStoreClient.class);
  private static final String FALL_MSG =
      "The Metastore cannot evaluate the partition filter for table: {}, pruning locally: {}";
  private final HiveConf hiveConf;

  public static StringPartitionFilterMetaStoreClient newClient(Configuration conf, IMetaStoreClient delegate) {
    return new StringPartitionFilterMetaStoreClient(delegate, conf);
  }

  public StringPartitionFilterMetaStoreClient(IMetaStoreClient delegate, Configuration conf) {
    super(delegate, conf);
    this.hiveConf = HiveConf.cloneConf(conf);
  }

  @Override
  public boolean listPartitionsByExpr(PartitionsByExprRequest req, List<Partition> result) throws TException {
    PartitionFilterCall call = new PartitionFilterCall(req);
    PartitionsByExprRequest wire = call.getWireRequest();
    return withFallback(() -> delegate.listPartitionsByExpr(wire, result),
        (partitionByNamesReq, ime) -> pruneLocal(partitionByNamesReq, ime, call, result), isUtf8Wire(wire));
  }

  @Override
  public boolean listPartitionsSpecByExpr(PartitionsByExprRequest req, List<PartitionSpec> result) throws TException {
    PartitionFilterCall call = new PartitionFilterCall(req);
    PartitionsByExprRequest wire = call.getWireRequest();
    return withFallback(() -> delegate.listPartitionsSpecByExpr(wire, result),
        (partitionByNamesReq, ime) -> {
          List<Partition> partitions = new ArrayList<>();
          boolean hasUnknown = pruneLocal(partitionByNamesReq, ime, call, partitions);
          addPartitionsAsSpecs(call.getTable(), partitions, result);
          return hasUnknown;
        }, isUtf8Wire(wire));
  }

  @Override
  public List<String> listPartitionNames(PartitionsByExprRequest req) throws TException {
    PartitionFilterCall call = new PartitionFilterCall(req);
    PartitionsByExprRequest wire = call.getWireRequest();
    return withFallback(() -> delegate.listPartitionNames(wire), (partitionByNamesReq, ime) -> {
      if (ime instanceof NoSuchObjectException) {
        return new ArrayList<>();
      }
      return pruneNames(partitionByNamesReq, ime, call);
    }, isUtf8Wire(wire));
  }

  @Override
  public List<Partition> dropPartitions(TableName tableName, RequestPartsSpec partsSpec, PartitionDropOptions options,
      EnvironmentContext context) throws TException {
    RequestPartsSpec wireSpec = convertDropPartsSpec(partsSpec);
    return withFallback(() -> delegate.dropPartitions(tableName, wireSpec, options, context),
        (partitionByNamesReq, ime) -> dropByNames(partitionByNamesReq, ime, tableName, partsSpec, options, context),
        hasUtf8Expr(wireSpec));
  }

  private RequestPartsSpec convertDropPartsSpec(RequestPartsSpec partsSpec) throws TException {
    if (!partsSpec.isSetExprs() || partsSpec.getExprs().isEmpty()) {
      return partsSpec;
    }
    RequestPartsSpec wire = partsSpec.deepCopy();
    List<DropPartitionsExpr> converted = new ArrayList<>(wire.getExprs().size());
    for (DropPartitionsExpr dpe : wire.getExprs()) {
      byte[] expr = dpe.getExpr();
      if (dpe.isExprIsUtf8() || isEmptyExpr(expr)) {
        converted.add(dpe);
        continue;
      }
      DropPartitionsExpr copy = dpe.deepCopy();
      ExprNodeDesc desc = PartitionExpressionForMetastore.deserializePartitionExpr(expr);
      String defaultPartitionName = HiveConf.getVar(conf, ConfVars.DEFAULT_PARTITION_NAME);
      copy.setExpr(toFilterBytes(desc, defaultPartitionName));
      copy.setExprIsUtf8(true);
      converted.add(copy);
    }
    wire.setExprs(converted);
    return wire;
  }

  private static boolean isUtf8Wire(PartitionsByExprRequest req) {
    return req.isSetExprIsUtf8() && req.isExprIsUtf8();
  }

  private static boolean hasUtf8Expr(RequestPartsSpec partsSpec) {
    return partsSpec != null && partsSpec.isSetExprs()
        && partsSpec.getExprs().stream().anyMatch(e -> e.isSetExprIsUtf8() && e.isExprIsUtf8());
  }

  private static boolean asClientEvalRequired(Exception e, boolean utf8ExprSent) {
    if (e instanceof IMetaStoreClient.IncompatibleMetastoreException) {
      return true;
    }
    String msg = e.getMessage();
    return msg != null && (msg.contains(PartFilterExprUtil.CLIENT_EVAL_PREFIX) || (utf8ExprSent && (msg.contains(
        "SerializationUtilities#deserializeObject") || msg.contains("Failed to deserialize the expression"))));
  }

  private <T> T withFallback(ThrowingSupplier<T> call, Fallback<T> fallback, boolean utf8ExprSent) throws TException {
    try {
      return call.get();
    } catch (TException e) {
      if (asClientEvalRequired(e, utf8ExprSent)) {
        GetPartitionsByNamesRequest request = getPartitionsByNamesRequest(e);
        return fallback.apply(request, e);
      }
      throw e;
    }
  }

  private GetPartitionsByNamesRequest getPartitionsByNamesRequest(TException e) {
    String message = e.getMessage();
    int messageStart = message.indexOf(PartFilterExprUtil.PARTITION_NAMES);
    if (messageStart < 0) {
      return null;
    }
    String encodedRequest = message.substring(messageStart + PartFilterExprUtil.PARTITION_NAMES.length());
    return MetaStoreUtils.decode(GetPartitionsByNamesRequest.class,
        Base64.getDecoder().decode(encodedRequest.getBytes(StandardCharsets.UTF_8)));
  }

  private boolean pruneLocal(GetPartitionsByNamesRequest request,
      TException incompatibleEx, PartitionFilterCall call,
      List<Partition> apiOut) throws TException {
    Table table = call.getTable();
    LOG.warn(FALL_MSG,
        TableName.getQualified(table.getCatName(), table.getDbName(), table.getTableName()),
        incompatibleEx.getMessage());
    try {
      return pruneBySequentialScan(request, table, apiOut, call, hiveConf);
    } catch (HiveException e) {
      throw new MetaException(e.getMessage());
    }
  }

  private static void addPartitionsAsSpecs(Table table, List<Partition> partitions, List<PartitionSpec> result) {
    if (partitions.isEmpty()) {
      return;
    }
    PartitionSpec partitionSpec = new PartitionSpec();
    PartitionListComposingSpec listSpec = new PartitionListComposingSpec(new ArrayList<>());
    listSpec.setPartitions(partitions);
    partitionSpec.setCatName(table.getCatalogName());
    partitionSpec.setDbName(table.getDbName());
    partitionSpec.setTableName(table.getTableName());
    partitionSpec.setRootPath(table.getSd().getLocation());
    partitionSpec.setPartitionList(listSpec);
    result.add(partitionSpec);
  }

  private List<String> getAllPartitionNames(GetPartitionsByNamesRequest request, Table table) throws TException {
    List<String> names;
    if (request != null) {
      names = request.isSetNames() ? new ArrayList<>(request.getNames()) : new ArrayList<>();
    } else {
      names = new ArrayList<>(delegate.listPartitionNames(table.getCatName(),
          table.getDbName(), table.getTableName(), (short) -1));
    }
    return names;
  }

  private List<String> pruneNames(GetPartitionsByNamesRequest request, TException ime, PartitionFilterCall call)
      throws TException {
    Table table = call.getTable();
    LOG.warn(FALL_MSG,
        TableName.getQualified(table.getCatName(), table.getDbName(), table.getTableName()),
        ime.getMessage());
    List<String> names = getAllPartitionNames(request, table);
    ExprNodeDesc expr = call.getExpr();
    if (expr != null) {
      try {
        PartitionPruner.prunePartitionNames(table.getPartColNames(), extractPartColTypes(table), expr,
            call.defaultPartitionName, names);
      } catch (HiveException e) {
        throw new MetaException(e.getMessage());
      }
    }
    String order = call.request.getOrder();
    if (order != null) {
      List<Object[]> orderSpecs = MetaStoreUtils.makeOrderSpecs(order);
      List<FieldSchema> partCols = table.getPartCols();
      names.sort((n1, n2) -> compareNames(partCols, orderSpecs, n1, n2, call.defaultPartitionName));
    }
    int maxParts = call.request.getMaxParts();
    if (maxParts >= 0 && names.size() > maxParts) {
      return new ArrayList<>(names.subList(0, maxParts));
    }
    return names;
  }

  private List<Partition> dropByNames(GetPartitionsByNamesRequest request, TException ime, TableName tableName,
      RequestPartsSpec partsSpec, PartitionDropOptions options, EnvironmentContext context) throws TException {
    // drop partitions by expr was failed
    LOG.warn(FALL_MSG, tableName, ime.getMessage());
    GetTableRequest getTableRequest = new GetTableRequest(tableName.getDb(), tableName.getTable());
    getTableRequest.setCatName(tableName.getCat());
    Table table = new Table(delegate.getTable(getTableRequest));
    List<String> allPartNames = getAllPartitionNames(request, table);
    if (request == null) {
      request = new GetPartitionsByNamesRequest(tableName.getDb(), table.getTableName());
      request.setNames(allPartNames);
    }
    try {
      Set<String> names = new LinkedHashSet<>();
      List<DropPartitionsExpr> dropExprs = partsSpec.getExprs();
      for (DropPartitionsExpr dropExpr : dropExprs) {
        PartitionsByExprRequest req = dropExprToListRequest(tableName, dropExpr);
        PartitionFilterCall call = new PartitionFilterCall(req);
        List<Partition> matched = new ArrayList<>();
        if (pruneBySequentialScan(request, table, matched, call, hiveConf)) {
          throw new HiveException("Unexpected unknown partitions to drop");
        }
        if (matched.isEmpty() && !options.ifExists) {
          throw new HiveException("Partition or table doesn't exist.");
        }
        for (Partition tPart : matched) {
          String name = Warehouse.makePartName(table.getPartCols(), tPart.getValues());
          if (dropExpr.isSetPartArchiveLevel() && MetaStoreUtils.isArchived(tPart)
              && MetaStoreUtils.getArchivingLevel(tPart) < dropExpr.getPartArchiveLevel()) {
            throw new HiveException("Cannot drop a subset of partitions in an archive, partition " + name);
          }
          names.add(name);
        }
      }
      if (names.isEmpty()) {
        return new ArrayList<>();
      }
      RequestPartsSpec byNames = new RequestPartsSpec();
      byNames.setNames(new ArrayList<>(names));
      return delegate.dropPartitions(tableName, byNames, options, context);
    } catch (HiveException e) {
      throw new MetaException(e.getMessage());
    }
  }

  private PartitionsByExprRequest dropExprToListRequest(TableName table, DropPartitionsExpr dropExpr) {
    byte[] exprBytes = dropExpr.getExpr() != null ? dropExpr.getExpr() : new byte[] {(byte) -1};
    PartitionsByExprRequest req =
        new PartitionsByExprRequest(table.getDb(), table.getTable(), ByteBuffer.wrap(exprBytes));
    if (dropExpr.isSetExprIsUtf8()) {
      req.setExprIsUtf8(dropExpr.isExprIsUtf8());
    }
    req.setCatName(table.getCat());
    return req;
  }

  private int compareNames(List<FieldSchema> partCols, List<Object[]> orderSpecs, String n1, String n2,
      String defaultPart) {
    for (Object[] spec : orderSpecs) {
      int idx = (Integer) spec[0];
      int c = comparePartValue(partCols.get(idx).getType(), partValue(n1, idx), partValue(n2, idx), defaultPart);
      if (c != 0) {
        return "DESC".equals(spec[1]) ? -c : c;
      }
    }
    return 0;
  }

  private static String partValue(String partName, int idx) {
    try {
      return new ArrayList<>(Warehouse.makeSpecFromName(partName).values()).get(idx);
    } catch (MetaException e) {
      throw new IllegalArgumentException(e);
    }
  }

  private static int comparePartValue(String type, String v1, String v2, String defaultPart) {
    boolean n1 = v1 == null || v1.equals(defaultPart);
    boolean n2 = v2 == null || v2.equals(defaultPart);
    if (n1 || n2) {
      return n1 == n2 ? 0 : (n1 ? -1 : 1);
    }
    String t = type.toLowerCase();
    if (t.matches("tinyint|smallint|int|bigint|float|double") || t.startsWith("decimal")) {
      try {
        return new java.math.BigDecimal(v1).compareTo(new java.math.BigDecimal(v2));
      } catch (NumberFormatException ignored) {
      }
    }
    return v1.compareTo(v2);
  }

  private boolean pruneBySequentialScan(GetPartitionsByNamesRequest req,
      Table tab, List<Partition> partitions, PartitionFilterCall call,
      HiveConf hiveConf) throws TException, HiveException {
    List<String> partNames = getAllPartitionNames(req, tab);

    ExprNodeDesc prunerExpr = call.getExpr();
    boolean hasUnknown = false;
    if (prunerExpr != null) {
      hasUnknown = PartitionPruner.prunePartitionNames(tab.getPartColNames(), extractPartColTypes(tab),
          prunerExpr, call.defaultPartitionName, partNames);
    }
    // maxParts -1 means all. 0 means none. Limit the names before fetching partition objects.
    int maxParts = call.request.getMaxParts();
    if (maxParts >= 0 && partNames.size() > maxParts) {
      partNames = new ArrayList<>(partNames.subList(0, maxParts));
    }
    if (partNames.isEmpty()) {
      return hasUnknown;
    }
    int batchSize = Math.max(1, MetastoreConf.getIntVar(hiveConf, MetastoreConf.ConfVars.BATCH_RETRIEVE_MAX));
    for (int start = 0; start < partNames.size(); start += batchSize) {
      GetPartitionsByNamesRequest request = new GetPartitionsByNamesRequest(
          MetaStoreUtils.prependCatalogToDbName(tab.getCatName(), tab.getDbName(), conf), tab.getTableName());
      request.setNames(new ArrayList<>(partNames.subList(start, Math.min(start + batchSize, partNames.size()))));
      if (call.request.isSetExcludeParamKeyPattern()) {
        request.setExcludeParamKeyPattern(call.request.getExcludeParamKeyPattern());
      }
      if (call.request.isSetIncludeParamKeyPattern()) {
        request.setIncludeParamKeyPattern(call.request.getIncludeParamKeyPattern());
      }
      if (call.request.isSetSkipColumnSchemaForPartition()) {
        request.setSkipColumnSchemaForPartition(call.request.isSkipColumnSchemaForPartition());
      }
      List<Partition> fetched = delegate.getPartitionsByNames(request).getPartitions();
      if (fetched != null) {
        // Keep the metastore projection. ql.metadata.Partition.initialize() would fill missing columns.
        partitions.addAll(fetched);
      }
    }
    return hasUnknown;
  }

  private List<PrimitiveTypeInfo> extractPartColTypes(Table tab) {
    List<FieldSchema> pCols = tab.getPartCols();
    List<PrimitiveTypeInfo> partColTypeInfos = new ArrayList<>(pCols.size());
    for (FieldSchema pCol : pCols) {
      partColTypeInfos.add(TypeInfoFactory.getPrimitiveTypeInfo(pCol.getType()));
    }
    return partColTypeInfos;
  }

  private byte[] toFilterBytes(ExprNodeDesc expr, String defaultPartitionName) throws MetaException {
    ExprNodeDesc copy = expr.clone();
    if (defaultPartitionName != null && !defaultPartitionName.isEmpty()) {
      try {
        ExprNodeDescUtils.replaceNullFiltersWithDefaultPartition(copy, defaultPartitionName);
      } catch (SemanticException e) {
        throw new MetaException("Failed to replace \"is null\" and \"is not null\" expression with default "
            + "partition: " + e.getMessage());
      }
    }
    return copy.getExprString().getBytes(StandardCharsets.UTF_8);
  }

  /** Clone used for local pruning. Equality with the default marker becomes isnull, matching the metastore proxy. */
  private ExprNodeDesc normalizeForPrune(ExprNodeDesc expr, String defaultPartitionName) throws MetaException {
    ExprNodeDesc copy = expr.clone();
    try {
      ExprNodeDescUtils.replaceEqualDefaultPartition(copy, defaultPartitionName);
    } catch (SemanticException e) {
      MetaException ex = new MetaException(e.getMessage());
      ex.initCause(e);
      throw ex;
    }
    return copy;
  }

  private static boolean isEmptyExpr(byte[] expr) {
    return expr == null || expr.length == 0 || (expr.length == 1 && expr[0] == -1);
  }

  @FunctionalInterface
  private interface ThrowingSupplier<T> {
    T get() throws TException;
  }

  @FunctionalInterface
  private interface Fallback<T> {
    T apply(GetPartitionsByNamesRequest request, TException ex) throws TException;
  }

  private class PartitionFilterCall {
    private final PartitionsByExprRequest request;
    private final String defaultPartitionName;
    private PartitionsByExprRequest wireRequest;
    private ExprNodeDesc convertedDesc;
    private Table table;

    PartitionFilterCall(PartitionsByExprRequest request) throws MetaException {
      this.request = Objects.requireNonNull(request, "request is null");
      this.defaultPartitionName = StringUtils.isNotEmpty(
          request.getDefaultPartitionName()) ? request.getDefaultPartitionName() : hiveConf.getVar(
          HiveConf.ConfVars.DEFAULT_PARTITION_NAME);
      if (request.isExprIsUtf8() || isEmptyExpr(request.getExpr())) {
        wireRequest = request;
      } else {
        ExprNodeDesc deserialized = PartitionExpressionForMetastore.deserializePartitionExpr(request.getExpr());
        wireRequest = request.deepCopy();
        wireRequest.setExpr(toFilterBytes(deserialized, defaultPartitionName));
        wireRequest.setExprIsUtf8(true);
        convertedDesc = normalizeForPrune(deserialized, defaultPartitionName);
      }
    }

    PartitionsByExprRequest getWireRequest() {
      return wireRequest;
    }

    ExprNodeDesc getExpr() throws MetaException {
      if (isEmptyExpr(request.getExpr())) {
        return null;
      }
      if (convertedDesc != null) {
        return convertedDesc;
      }
      if (request.isExprIsUtf8()) {
        throw new MetaException(
            "Cannot locally prune a UTF-8 partition filter without a serialized expression on the request");
      }
      convertedDesc = normalizeForPrune(
          PartitionExpressionForMetastore.deserializePartitionExpr(request.getExpr()), defaultPartitionName);
      return convertedDesc;
    }

    Table getTable() throws TException {
      if (table != null) {
        return table;
      }
      String catName = request.getCatName() != null ? request.getCatName() : MetaStoreUtils.getDefaultCatalog(conf);
      GetTableRequest getTableRequest = new GetTableRequest(request.getDbName(), request.getTblName());
      getTableRequest.setCatName(catName);
      table = new Table(delegate.getTable(getTableRequest));
      return table;
    }
  }
}
