/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iceberg.mr.hive;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.HiveMetaHook;
import org.apache.hadoop.hive.metastore.PartitionDropOptions;
import org.apache.hadoop.hive.metastore.Warehouse;
import org.apache.hadoop.hive.metastore.api.DropPartitionsExpr;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.RequestPartsSpec;
import org.apache.hadoop.hive.metastore.api.SQLDefaultConstraint;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.hive.metastore.client.ThriftHiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.partition.spec.PartitionSpecProxy;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.apache.hadoop.hive.ql.ddl.misc.sortoder.SortFieldDesc;
import org.apache.hadoop.hive.ql.ddl.table.AlterTableType;
import org.apache.hadoop.hive.ql.exec.SerializationUtilities;
import org.apache.hadoop.hive.ql.io.AcidUtils;
import org.apache.hadoop.hive.ql.io.sarg.ConvertAstToSearchArg;
import org.apache.hadoop.hive.ql.io.sarg.PredicateLeaf;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.HiveUtils;
import org.apache.hadoop.hive.ql.parse.PartitionTransform;
import org.apache.hadoop.hive.ql.parse.TransformSpec;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.hadoop.hive.ql.session.SessionStateUtil;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.typeinfo.ListTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.MapTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.StructTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoUtils;
import org.apache.hadoop.util.StringUtils;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.PartitionsTable;
import org.apache.iceberg.ReplaceSortOrder;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdatePartitionSpec;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.expressions.UnboundTerm;
import org.apache.iceberg.hive.CachedClientPool;
import org.apache.iceberg.hive.HMSTablePropertyHelper;
import org.apache.iceberg.hive.HiveLock;
import org.apache.iceberg.hive.HiveSchemaUtil;
import org.apache.iceberg.hive.HiveTableOperations;
import org.apache.iceberg.hive.IcebergTableProperties;
import org.apache.iceberg.hive.IcebergViewSupport;
import org.apache.iceberg.hive.MetastoreLock;
import org.apache.iceberg.hive.NoLock;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.mr.Catalogs;
import org.apache.iceberg.mr.InputFormatConfig;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Splitter;
import org.apache.iceberg.relocated.com.google.common.base.Suppliers;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.StructProjection;
import org.apache.iceberg.util.Tasks;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HiveIcebergMetaHook extends BaseHiveIcebergMetaHook {
  private static final Logger LOG = LoggerFactory.getLogger(HiveIcebergMetaHook.class);
  static final EnumSet<AlterTableType> SUPPORTED_ALTER_OPS = EnumSet.of(
      AlterTableType.ADDCOLS, AlterTableType.REPLACE_COLUMNS, AlterTableType.RENAME_COLUMN, AlterTableType.DROP_COLUMN,
      AlterTableType.ADDPROPS, AlterTableType.DROPPROPS, AlterTableType.SETPARTITIONSPEC,
      AlterTableType.UPDATE_COLUMNS, AlterTableType.RENAME, AlterTableType.EXECUTE, AlterTableType.CREATE_BRANCH,
      AlterTableType.CREATE_TAG, AlterTableType.DROP_BRANCH, AlterTableType.RENAME_BRANCH, AlterTableType.DROPPARTITION,
      AlterTableType.DROP_TAG, AlterTableType.COMPACT, AlterTableType.REPLACE_SNAPSHOTREF);
  private static final List<String> MIGRATION_ALLOWED_SOURCE_FORMATS = ImmutableList.of(
      FileFormat.PARQUET.name().toLowerCase(),
      FileFormat.ORC.name().toLowerCase(),
      FileFormat.AVRO.name().toLowerCase());
  private static final Set<String> METADATA_FILE_PROPS = ImmutableSet.of(
      BaseMetastoreTableOperations.METADATA_LOCATION_PROP, BaseMetastoreTableOperations.METADATA_HASH_PROP);
  private static final PartitionDropOptions DROP_OPTIONS = new PartitionDropOptions().deleteData(false).ifExists(true);
  private static final List<org.apache.commons.lang3.tuple.Pair<Integer, byte[]>> EMPTY_FILTER =
      Lists.newArrayList(org.apache.commons.lang3.tuple.Pair.of(1, new byte[0]));
  static final String MIGRATED_TO_ICEBERG = "MIGRATED_TO_ICEBERG";
  static final String MANUAL_ICEBERG_METADATA_LOCATION_CHANGE = "MANUAL_ICEBERG_METADATA_LOCATION_CHANGE";

  private boolean deleteIcebergTable;
  private FileIO deleteIo;
  private TableMetadata deleteMetadata;
  private boolean isTableMigration;
  private PreAlterTableProperties preAlterTableProperties;
  private UpdateSchema updateSchema;
  private Transaction transaction;
  private Pair<Integer, Type.PrimitiveType> unknownTypePromotion;
  private AlterTableType currentAlterTableOp;
  private HiveLock commitLock;
  private List<SQLDefaultConstraint> sqlDefaultConstraints;
  private boolean createTableCommitted;

  public HiveIcebergMetaHook(Configuration conf) {
    super(conf);
  }

  @Override
  public void rollbackCreateTable(org.apache.hadoop.hive.metastore.api.Table hmsTable) {
    if (createTableCommitted && tableProperties != null && Catalogs.hiveCatalog(conf, tableProperties)) {
      try {
        Catalogs.dropTable(conf, tableProperties);
      } catch (Exception e) {
        LOG.warn("Failed to clean up table during rollback of CREATE TABLE for {}.{}",
            hmsTable.getDbName(), hmsTable.getTableName(), e);
      }
    }
  }

  @Override
  public void commitCreateTable(org.apache.hadoop.hive.metastore.api.Table hmsTable) {
    createTableCommitted = true;
    if (HiveTableUtil.isIcebergView(hmsTable)) {
      tableProperties = IcebergTableProperties.getTableProperties(hmsTable, conf);
      Map<String, String> tblProps =
          hmsTable.getParameters() == null ? Maps.newHashMap() : Maps.newHashMap(hmsTable.getParameters());
      String comment = tblProps.get("comment");
      IcebergViewSupport.createOrReplaceView(
          conf,
          hmsTable.getDbName(),
          hmsTable.getTableName(),
          hmsTable.getSd().getCols(),
          hmsTable.getViewExpandedText(),
          tblProps,
          comment);
      return;
    }
    if (icebergTable == null) {

      setFileFormat(tableProperties.getProperty(TableProperties.DEFAULT_FILE_FORMAT));

      String metadataLocation = hmsTable.getParameters().get(BaseMetastoreTableOperations.METADATA_LOCATION_PROP);
      Table table;
      if (metadataLocation != null) {
        table = Catalogs.registerTable(conf, tableProperties, metadataLocation);
      } else {
        table = Catalogs.createTable(conf, tableProperties);
      }

      if (!HiveTableUtil.isCtas(tableProperties)) {
        return;
      }

      // set this in the query state so that we can rollback the table in the lifecycle hook in case of failures
      String tableIdentifier = tableProperties.getProperty(Catalogs.NAME);
      SessionStateUtil.addResource(conf, InputFormatConfig.CTAS_TABLE_NAME, tableIdentifier);
      SessionStateUtil.addResource(conf, tableIdentifier, table);

      HiveTableUtil.createFileForTableObject(table, conf);
    }
  }

  @Override
  public void preDropTable(org.apache.hadoop.hive.metastore.api.Table hmsTable, boolean deleteData) {
    this.tableProperties = IcebergTableProperties.getTableProperties(hmsTable, conf);
    this.deleteIcebergTable = hmsTable.getParameters() != null &&
        "TRUE".equalsIgnoreCase(hmsTable.getParameters().get(InputFormatConfig.EXTERNAL_TABLE_PURGE));

    if (deleteIcebergTable && Catalogs.hiveCatalog(conf, tableProperties) && deleteData) {
      // Store the metadata and the io for deleting the actual table data
      try {
        String metadataLocation = hmsTable.getParameters().get(BaseMetastoreTableOperations.METADATA_LOCATION_PROP);
        this.deleteIo = Catalogs.loadTable(conf, tableProperties).io();
        this.deleteMetadata = TableMetadataParser.read(deleteIo, metadataLocation);
      } catch (Exception e) {
        LOG.error("preDropTable: Error during loading Iceberg table or parsing its metadata for HMS table: {}.{}. " +
                "In some cases, this might lead to undeleted metadata files under the table directory: {}. " +
                "Please double check and, if needed, manually delete any dangling files/folders, if any. " +
                "In spite of this error, the HMS table drop operation should proceed as normal.",
            hmsTable.getDbName(), hmsTable.getTableName(), hmsTable.getSd().getLocation(), e);
      }
    }
  }

  @Override
  public void commitDropTable(org.apache.hadoop.hive.metastore.api.Table hmsTable, boolean deleteData) {
    if (deleteData && deleteIcebergTable) {
      try {
        if (!Catalogs.hiveCatalog(conf, tableProperties)) {
          LOG.info("Dropping with purge all the data for table {}.{}", hmsTable.getDbName(), hmsTable.getTableName());
          Catalogs.dropTable(conf, tableProperties);
        } else {
          // do nothing if metadata folder has been deleted already (Hive 4 behaviour for purge=TRUE)
          if (deleteMetadata != null && deleteIo.newInputFile(deleteMetadata.location()).exists()) {
            CatalogUtil.dropTableData(deleteIo, deleteMetadata);
          }
        }
      } catch (Exception e) {
        // we want to successfully complete the Hive DROP TABLE command despite catalog-related exceptions here
        // e.g. we wish to successfully delete a Hive table even if the underlying Hadoop table has already been deleted
        LOG.warn("Exception during commitDropTable operation for table {}.{}.",
            hmsTable.getDbName(), hmsTable.getTableName(), e);
      }
    }
  }

  @Override
  public void preAlterTable(org.apache.hadoop.hive.metastore.api.Table hmsTable, EnvironmentContext context)
      throws MetaException {
    if (HiveTableUtil.isIcebergView(hmsTable)) {
      currentAlterTableOp = null;
      if (commitLock == null) {
        commitLock = new NoLock();
      }
      commitLock.lock();
      tableProperties = IcebergTableProperties.getTableProperties(hmsTable, conf);
      return;
    }
    tableProperties = IcebergTableProperties.getTableProperties(hmsTable, conf);
    setupAlterOperationType(hmsTable, context);
    if (AlterTableType.RENAME.equals(currentAlterTableOp)) {
      tableProperties.put(Catalogs.NAME, TableIdentifier.of(context.getProperties().get(OLD_DB_NAME),
          context.getProperties().get(OLD_TABLE_NAME)).toString());
    }
    if (commitLock == null) {
      commitLock = lockObject(hmsTable);
    }

    try {
      commitLock.lock();
      doPreAlterTable(hmsTable, context);
    } catch (Exception e) {
      commitLock.unlock();
      throw new MetaException(StringUtils.stringifyException(e));
    }
  }

  /**
   * An alter without an operation type (e.g. a stats update) commits nothing to Iceberg: the metadata_location CAS
   * protects it instead of the lock.
   */
  private HiveLock lockObject(org.apache.hadoop.hive.metastore.api.Table hmsTable) {
    if (currentAlterTableOp == null || !HiveTableOperations.hiveLockEnabled(hmsTable.getParameters(), conf)) {
      return new NoLock();
    } else {
      return new MetastoreLock(
          conf,
          newClientPool(),
          tableProperties.getProperty(Catalogs.NAME), hmsTable.getDbName(),
          hmsTable.getTableName());
    }
  }

  private CachedClientPool newClientPool() {
    return new CachedClientPool(conf, Maps.fromProperties(tableProperties));
  }

  private void doPreAlterTable(org.apache.hadoop.hive.metastore.api.Table hmsTable, EnvironmentContext context)
      throws TException {
    if (currentAlterTableOp == null) {
      refreshMetadataLocation(hmsTable, context);
      return;
    }
    try {
      icebergTable = IcebergTableUtil.getTable(conf, tableProperties, true);
    } catch (NoSuchTableException nte) {
      context.getProperties().put(MIGRATE_HIVE_TO_ICEBERG, "true");
      // If the iceberg table does not exist, then this is an ALTER command aimed at migrating the table to iceberg
      // First we must check whether it's eligible for migration to iceberg
      // If so, we will create the iceberg table in commitAlterTable and go ahead with the migration
      assertTableCanBeMigrated(hmsTable);
      isTableMigration = true;

      StorageDescriptor sd = hmsTable.getSd();
      preAlterTableProperties = new PreAlterTableProperties();
      preAlterTableProperties.tableLocation = sd.getLocation();
      preAlterTableProperties.format = sd.getInputFormat();
      preAlterTableProperties.schema =
          schema(tableProperties, hmsTable, Collections.emptySet(), Collections.emptyList());
      preAlterTableProperties.partitionKeys = hmsTable.getPartitionKeys();

      context.getProperties().put(HiveMetaHook.ALLOW_PARTITION_KEY_CHANGE, "true");
      // If there are partition keys specified remove them from the HMS table and add them to the column list
      try {
        Hive db = SessionState.get().getHiveDb();
        preAlterTableProperties.partitionSpecProxy = db.getMSC().listPartitionSpecs(
            hmsTable.getCatName(), hmsTable.getDbName(), hmsTable.getTableName(), Integer.MAX_VALUE);
        if (hmsTable.isSetPartitionKeys() && !hmsTable.getPartitionKeys().isEmpty()) {
          db.dropPartitions(hmsTable.getDbName(), hmsTable.getTableName(), EMPTY_FILTER, DROP_OPTIONS);

          List<TransformSpec> spec = PartitionTransform.getPartitionTransformSpec(hmsTable.getPartitionKeys());
          SessionStateUtil.addResourceOrThrow(conf, hive_metastoreConstants.PARTITION_TRANSFORM_SPEC, spec);
          hmsTable.getSd().getCols().addAll(hmsTable.getPartitionKeys());
          hmsTable.setPartitionKeysIsSet(false);
        }
      } catch (MetaException me) {
        throw me;
      } catch (HiveException | TException e) {
        throw new MetaException(StringUtils.stringifyException(e));
      }

      preAlterTableProperties.spec = spec(conf, preAlterTableProperties.schema, hmsTable);

      sd.setInputFormat(HiveIcebergInputFormat.class.getCanonicalName());
      sd.setOutputFormat(HiveIcebergOutputFormat.class.getCanonicalName());
      sd.setSerdeInfo(new SerDeInfo("icebergSerde", HiveIcebergSerDe.class.getCanonicalName(), Collections.emptyMap()));
      setCommonHmsTablePropertiesForIceberg(hmsTable);
      // set an additional table prop to designate that this table has been migrated to Iceberg, i.e.
      // all or some of its data files have not been written out using the Iceberg writer, and therefore those data
      // files do not contain Iceberg field IDs. This makes certain schema evolution operations problematic, so we
      // want to disable these ops for now using this new table prop
      hmsTable.getParameters().put(MIGRATED_TO_ICEBERG, "true");
      NameMapping nameMapping = MappingUtil.create(preAlterTableProperties.schema);
      hmsTable.getParameters().put(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(nameMapping));
    }

    if (!isTableMigration) {
      assertFileFormatSupportsSchema(alteredFileFormat(hmsTable), () -> alteredSchema(hmsTable));
    }

    if (AlterTableType.ADDCOLS.equals(currentAlterTableOp)) {
      handleAddColumns(hmsTable);
    } else if (AlterTableType.REPLACE_COLUMNS.equals(currentAlterTableOp)) {
      assertNotMigratedTable(hmsTable.getParameters(), currentAlterTableOp.getName().toUpperCase());
      handleReplaceColumns(hmsTable);
    } else if (AlterTableType.DROP_COLUMN.equals(currentAlterTableOp)) {
      assertNotMigratedTable(hmsTable.getParameters(), currentAlterTableOp.getName().toUpperCase());
      handleDropColumn(hmsTable);
    } else if (AlterTableType.RENAME_COLUMN.equals(currentAlterTableOp)) {
      // passing in the "CHANGE COLUMN" string instead, since RENAME COLUMN is not part of SQL syntax (not to mention
      // that users can change data types or reorder columns too with this alter op type, so its name is misleading..)
      assertNotMigratedTable(hmsTable.getParameters(), "CHANGE COLUMN");
      handleChangeColumn(hmsTable);
    } else {
      setWriteModeDefaults(icebergTable, hmsTable.getParameters(), context);
      assertNotCrossTableMetadataLocationChange(hmsTable.getParameters(), context);
    }

  }

  /**
   * Perform a check on the current iceberg table whether a metadata change can be performed. A table is eligible if
   * the current metadata uuid and the new metadata uuid matches.
   * @param tblParams hms table properties, must be non-null
   */
  private void assertNotCrossTableMetadataLocationChange(Map<String, String> tblParams, EnvironmentContext context) {
    if (tblParams.containsKey(BaseMetastoreTableOperations.METADATA_LOCATION_PROP)) {
      Preconditions.checkArgument(icebergTable != null,
          "Cannot perform table migration to Iceberg and setting the snapshot location in one step. " +
              "Please migrate the table first");
      String newMetadataLocation = tblParams.get(BaseMetastoreTableOperations.METADATA_LOCATION_PROP);
      FileIO io = ((BaseTable) icebergTable).operations().io();
      TableMetadata newMetadata = TableMetadataParser.read(io, newMetadataLocation);
      TableMetadata currentMetadata = ((BaseTable) icebergTable).operations().current();
      if (!currentMetadata.uuid().equals(newMetadata.uuid())) {
        throw new UnsupportedOperationException(
            String.format("Cannot change iceberg table %s metadata location pointing to another table's metadata %s",
                icebergTable.name(), newMetadataLocation)
        );
      }
      if (!currentMetadata.metadataFileLocation().equals(newMetadataLocation) &&
          !context.getProperties().containsKey(MANUAL_ICEBERG_METADATA_LOCATION_CHANGE)) {
        // If we got here then this is an alter table operation where the table to be changed had an Iceberg commit
        // meanwhile. The base metadata locations differ, while we know that this wasn't an intentional, manual
        // metadata_location set by a user. To protect the interim commit we need to refresh the metadata file location.
        tblParams.put(BaseMetastoreTableOperations.METADATA_LOCATION_PROP, currentMetadata.metadataFileLocation());
        // The hash must belong to the refreshed file: a stale one makes an encrypted table fail every later load.
        HMSTablePropertyHelper.setMetadataHash(currentMetadata, tblParams);
        LOG.warn("Detected an alter table operation attempting to do alterations on an Iceberg table with a stale " +
            "metadata_location. Considered base metadata_location: {}, Actual metadata_location: {}. Will override " +
            "this request with the refreshed metadata_location in order to preserve the concurrent commit.",
            newMetadataLocation, currentMetadata.metadataFileLocation());
      }
      setExpectedMetadataLocation(currentMetadata.metadataFileLocation(), context);
    }
  }

  /**
   * Makes the alter carry the current metadata location, read from HMS as HiveTableOperations does, with the metadata
   * hash that belongs to it.
   */
  private void refreshMetadataLocation(org.apache.hadoop.hive.metastore.api.Table hmsTable, EnvironmentContext context)
      throws TException {
    Map<String, String> params = hmsTable.getParameters();
    if (!params.containsKey(BaseMetastoreTableOperations.METADATA_LOCATION_PROP)) {
      return;
    }
    Map<String, String> currentParams;
    try {
      currentParams = newClientPool()
          .run(client -> client.getTable(hmsTable.getDbName(), hmsTable.getTableName()))
          .getParameters();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException("Interrupted during refresh", e);
    }
    params.putAll(Maps.filterKeys(currentParams, METADATA_FILE_PROPS::contains));
    String metadataLocation = currentParams.get(BaseMetastoreTableOperations.METADATA_LOCATION_PROP);
    setExpectedMetadataLocation(metadataLocation, context);
  }

  /**
   * Without a lock, HMS applies the alter only if no commit moved the metadata location since it was read.
   * No-op under the HMS lock: the lock and the CAS are alternatives, as in HiveTableOperations.doCommit.
   */
  private void setExpectedMetadataLocation(String currentMetadataLocation, EnvironmentContext context) {
    if (commitLock instanceof NoLock) {
      context.putToProperties(hive_metastoreConstants.EXPECTED_PARAMETER_KEY,
          BaseMetastoreTableOperations.METADATA_LOCATION_PROP);
      context.putToProperties(hive_metastoreConstants.EXPECTED_PARAMETER_VALUE, currentMetadataLocation);
    }
  }

  private void assertNotMigratedTable(Map<String, String> tblParams, String opType) {
    if (Boolean.parseBoolean(tblParams.get(MIGRATED_TO_ICEBERG))) {
      throw new UnsupportedOperationException(
          String.format("Cannot perform %s operation on a migrated Iceberg table.", opType));
    }
  }

  /**
   * Checks if the table can be migrated to iceberg format. An eligible table is:
   * - external
   * - not temporary
   * - not acid
   * - uses one of supported file formats
   * @param hmsTable the table which should be migrated to iceberg, if eligible
   * @throws MetaException if the table is not eligible for migration due to violating one of the conditions above
   */
  private void assertTableCanBeMigrated(org.apache.hadoop.hive.metastore.api.Table hmsTable)
      throws MetaException {
    StorageDescriptor sd = hmsTable.getSd();
    boolean hasCorrectTableType = MetaStoreUtils.isExternalTable(hmsTable) && !hmsTable.isTemporary() &&
        !AcidUtils.isTransactionalTable(hmsTable);
    if (!hasCorrectTableType) {
      throw new MetaException("Converting non-external, temporary or transactional hive table to iceberg " +
          "table is not allowed.");
    }
    boolean hasCorrectFileFormat = MIGRATION_ALLOWED_SOURCE_FORMATS.stream()
        .anyMatch(f -> sd.getInputFormat().toLowerCase().contains(f));
    if (!hasCorrectFileFormat) {
      throw new MetaException("Cannot convert hive table to iceberg with input format: " + sd.getInputFormat());
    }

    List<TypeInfo> typeInfos = hmsTable.getSd().getCols().stream()
        .map(f -> TypeInfoUtils.getTypeInfoFromTypeString(f.getType()))
        .toList();
    for (TypeInfo typeInfo : typeInfos) {
      validateColumnType(typeInfo);
    }
  }

  private void validateColumnType(TypeInfo typeInfo) throws MetaException {
    switch (typeInfo.getCategory()) {
      case PRIMITIVE:
        PrimitiveObjectInspector.PrimitiveCategory primitiveCategory =
            ((PrimitiveTypeInfo) typeInfo).getPrimitiveCategory();
        if (primitiveCategory.equals(PrimitiveObjectInspector.PrimitiveCategory.CHAR) || primitiveCategory.equals(
            PrimitiveObjectInspector.PrimitiveCategory.VARCHAR)) {
          throw new MetaException(String.format(
              "Cannot convert hive table to iceberg that contains column type %s. " + "Use string type columns instead",
             primitiveCategory));
        }
        break;
      case STRUCT:
        List<TypeInfo> structTypeInfos = ((StructTypeInfo) typeInfo).getAllStructFieldTypeInfos();
        for (TypeInfo structTypeInfo : structTypeInfos) {
          validateColumnType(structTypeInfo);
        }
        break;
      case LIST:
        validateColumnType(((ListTypeInfo) typeInfo).getListElementTypeInfo());
        break;
      case MAP:
        MapTypeInfo mapTypeInfo = (MapTypeInfo) typeInfo;
        validateColumnType(mapTypeInfo.getMapKeyTypeInfo());
        validateColumnType(mapTypeInfo.getMapValueTypeInfo());
        break;
    }
  }


  @Override
  public void commitAlterTable(org.apache.hadoop.hive.metastore.api.Table hmsTable, EnvironmentContext context)
      throws MetaException {
    if (commitLock == null) {
      throw new IllegalStateException("Hive commit lock should already be set");
    }
    if (HiveTableUtil.isIcebergView(hmsTable)) {
      tableProperties = IcebergTableProperties.getTableProperties(hmsTable, conf);
      Map<String, String> tblProps =
          hmsTable.getParameters() == null ? Maps.newHashMap() : Maps.newHashMap(hmsTable.getParameters());
      String comment = tblProps.get("comment");
      IcebergViewSupport.createOrReplaceView(
          conf,
          hmsTable.getDbName(),
          hmsTable.getTableName(),
          hmsTable.getSd().getCols(),
          hmsTable.getViewExpandedText(),
          tblProps,
          comment);
      return;
    }
    commitLock.unlock();
    if (isTableMigration) {
      tableProperties = IcebergTableProperties.getTableProperties(hmsTable, conf);
      tableProperties.put(InputFormatConfig.TABLE_SCHEMA, SchemaParser.toJson(preAlterTableProperties.schema));
      tableProperties.put(InputFormatConfig.PARTITION_SPEC, PartitionSpecParser.toJson(preAlterTableProperties.spec));
      setFileFormat(preAlterTableProperties.format);
      HiveTableUtil.importFiles(preAlterTableProperties.tableLocation, preAlterTableProperties.format,
          preAlterTableProperties.partitionSpecProxy, preAlterTableProperties.partitionKeys, tableProperties, conf);
    } else if (currentAlterTableOp != null) {
      switch (currentAlterTableOp) {
        case DROP_COLUMN:
        case REPLACE_COLUMNS:
        case RENAME_COLUMN:
        case ADDCOLS:
          if (unknownTypePromotion != null) {
            commitUnknownTypePromotion(hmsTable);
          } else if (transaction != null) {
            transaction.commitTransaction();
          }
          setSqlDefaultConstraints();
          break;
        case ADDPROPS:
        case DROPPROPS:
          alterTableProperties(hmsTable, context.getProperties());
          break;
        case SETPARTITIONSPEC:
          IcebergTableUtil.updateSpec(conf, icebergTable);
          break;
        case RENAME:
          Catalogs.renameTable(conf, tableProperties, TableIdentifier.of(hmsTable.getDbName(),
              hmsTable.getTableName()));
          break;
      }
    }
  }

  private void setSqlDefaultConstraints() {
    try {
      if (sqlDefaultConstraints != null && !sqlDefaultConstraints.isEmpty()) {
        SessionState.get().getHiveDb().addDefaultConstraint(sqlDefaultConstraints);
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public void rollbackAlterTable(org.apache.hadoop.hive.metastore.api.Table hmsTable, EnvironmentContext context) {
    if (commitLock == null) {
      throw new IllegalStateException("Hive commit lock should already be set");
    }
    commitLock.unlock();
    if (Boolean.parseBoolean(context.getProperties().getOrDefault(MIGRATE_HIVE_TO_ICEBERG, "false"))) {
      LOG.debug("Initiating rollback for table {} at location {}",
          hmsTable.getTableName(), hmsTable.getSd().getLocation());
      context.getProperties().put(INITIALIZE_ROLLBACK_MIGRATION, "true");
      this.tableProperties = IcebergTableProperties.getTableProperties(hmsTable, conf);
      try {
        this.icebergTable = Catalogs.loadTable(conf, tableProperties);
      } catch (NoSuchTableException nte) {
        // iceberg table was not yet created, no need to delete the metadata dir separately
        return;
      }

      // we want to keep the data files but get rid of the metadata directory
      String metadataLocation = TableUtil.metadataFileLocation(this.icebergTable);
      try {
        Path path = new Path(metadataLocation).getParent();
        FileSystem.get(path.toUri(), conf).delete(path, true);
        LOG.debug("Metadata directory of iceberg table {} at location {} was deleted",
            icebergTable.name(), path);
      } catch (IOException e) {
        // the file doesn't exists, do nothing
      }
    }
  }

  @Override
  public void preTruncateTable(org.apache.hadoop.hive.metastore.api.Table table, EnvironmentContext context,
      List<String> partNames) throws MetaException {

    this.tableProperties = IcebergTableProperties.getTableProperties(table, conf);
    this.icebergTable = Catalogs.loadTable(conf, tableProperties);

    Expression predicate = generateExprFromPartitionNames(partNames);

    DeleteFiles delete = icebergTable.newDelete();
    String branchName = context.getProperties().get(Catalogs.SNAPSHOT_REF);
    if (branchName != null) {
      delete.toBranch(HiveUtils.getTableSnapshotRef(branchName));
    }

    delete.deleteFromRowFilter(predicate);
    delete.commit();
    context.putToProperties("truncateSkipDataDeletion", "true");
  }

  private Expression generateExprFromPartitionNames(List<String> partNames) throws MetaException {
    if (CollectionUtils.isEmpty(partNames)) {
      return Expressions.alwaysTrue();
    }

    Map<String, PartitionField> partitionFields = icebergTable.spec().fields().stream()
        .collect(Collectors.toMap(PartitionField::name, Function.identity()));
    Expression predicate = Expressions.alwaysFalse();

    for (String partName : partNames) {
      try {
        Map<String, String> partitionSpec = Warehouse.makeSpecFromName(partName);
        Expression partitionExpr = IcebergTableUtil.buildPartitionExpr(
            icebergTable, partitionSpec, partitionFields);

        predicate = Expressions.or(predicate, partitionExpr);
      } catch (Exception e) {
        throw new MetaException(
            "Failed to generate expression for partition: " + partName + ". " + e.getMessage());
      }
    }

    return predicate;
  }

  private void alterTableProperties(org.apache.hadoop.hive.metastore.api.Table hmsTable,
      Map<String, String> contextProperties) {
    Map<String, String> hmsTableParameters = hmsTable.getParameters();
    Splitter splitter = Splitter.on(PROPERTIES_SEPARATOR);
    UpdateProperties icebergUpdateProperties = icebergTable.updateProperties();

    if (contextProperties.containsKey(SET_PROPERTIES)) {
      List<String> propertiesToSet = splitter.splitToList(contextProperties.get(SET_PROPERTIES));

      // Define handlers for properties that need special processing
      Map<String, Consumer<String>> propertyHandlers = Maps.newHashMap();
      propertyHandlers.put(TableProperties.DEFAULT_SORT_ORDER,
          key -> handleDefaultSortOrder(hmsTable, hmsTableParameters));

      // Process each property using handlers or default behavior
      propertiesToSet.forEach(key ->
          propertyHandlers.getOrDefault(key,
              k -> icebergUpdateProperties.set(k, hmsTableParameters.get(k))
          ).accept(key)
      );
    } else if (contextProperties.containsKey(UNSET_PROPERTIES)) {
      splitter.splitToList(contextProperties.get(UNSET_PROPERTIES)).forEach(icebergUpdateProperties::remove);
    }

    icebergUpdateProperties.commit();
  }

  /**
   * Handles conversion of Hive SortFields JSON to Iceberg SortOrder.
   * Uses Iceberg's replaceSortOrder() API to properly handle the reserved property.
   */
  private void handleDefaultSortOrder(org.apache.hadoop.hive.metastore.api.Table hmsTable,
      Map<String, String> hmsTableParameters) {
    String sortOrderJSONString = hmsTableParameters.get(TableProperties.DEFAULT_SORT_ORDER);

    List<SortFieldDesc> sortFieldDescList = parseSortFieldsJSON(sortOrderJSONString);
    if (sortFieldDescList != null) {
      try {
        ReplaceSortOrder replaceSortOrder = icebergTable.replaceSortOrder();

        // Chain all the sort field additions
        for (SortFieldDesc fieldDesc : sortFieldDescList) {
          NullOrder nullOrder = convertNullOrder(fieldDesc.getNullOrdering());

          BiConsumer<String, NullOrder> sortMethod =
              fieldDesc.getDirection() == SortFieldDesc.SortDirection.ASC ?
                  replaceSortOrder::asc : replaceSortOrder::desc;

          sortMethod.accept(fieldDesc.getColumnName(), nullOrder);
        }

        replaceSortOrder.commit();

        // Update HMS table parameters with the Iceberg SortOrder JSON
        SortOrder newSortOrder = icebergTable.sortOrder();
        hmsTableParameters.put(TableProperties.DEFAULT_SORT_ORDER, SortOrderParser.toJson(newSortOrder));

        LOG.debug("Successfully set sort order for table {}: {}", hmsTable.getTableName(), newSortOrder);
      } catch (Exception e) {
        LOG.warn("Failed to apply sort order for table {}: {}", hmsTable.getTableName(), sortOrderJSONString, e);
      }
    }
  }

  private void setupAlterOperationType(org.apache.hadoop.hive.metastore.api.Table hmsTable,
      EnvironmentContext context) throws MetaException {
    TableName tableName = new TableName(hmsTable.getCatName(), hmsTable.getDbName(), hmsTable.getTableName());
    if (context == null || context.getProperties() == null) {
      throw new MetaException("ALTER TABLE operation type on Iceberg table " + tableName +
          " could not be determined.");
    }
    String stringOpType = context.getProperties().get(ALTER_TABLE_OPERATION_TYPE);
    if (stringOpType != null) {
      currentAlterTableOp = AlterTableType.valueOf(stringOpType);
      if (SUPPORTED_ALTER_OPS.stream().noneMatch(op -> op.equals(currentAlterTableOp))) {
        throw new MetaException(
            "Unsupported ALTER TABLE operation type on Iceberg table " + tableName + ", must be one of: " +
                SUPPORTED_ALTER_OPS);
      }

      if (currentAlterTableOp != AlterTableType.ADDPROPS && Catalogs.hiveCatalog(conf, tableProperties)) {
        context.getProperties().put(SKIP_METASTORE_ALTER, "true");
      }
    }
  }

  private String alteredFileFormat(org.apache.hadoop.hive.metastore.api.Table hmsTable) {
    return hmsTable.getParameters().getOrDefault(TableProperties.DEFAULT_FILE_FORMAT,
        icebergTable.properties().get(TableProperties.DEFAULT_FILE_FORMAT));
  }

  private Schema alteredSchema(org.apache.hadoop.hive.metastore.api.Table hmsTable) {
    if (AlterTableType.ADDCOLS.equals(currentAlterTableOp) ||
        AlterTableType.REPLACE_COLUMNS.equals(currentAlterTableOp) ||
        AlterTableType.RENAME_COLUMN.equals(currentAlterTableOp)) {
      return HiveSchemaUtil.convert(hmsTable.getSd().getCols(), Collections.emptyMap(), true);
    }
    return icebergTable.schema();
  }

  private void setFileFormat(String format) {
    if (format == null) {
      return;
    }

    String lowerCaseFormat = format.toLowerCase();
    for (FileFormat fileFormat : FileFormat.values()) {
      if (lowerCaseFormat.contains(fileFormat.getLabel())) {
        tableProperties.put(TableProperties.DEFAULT_FILE_FORMAT, fileFormat.getLabel());
      }
    }
  }

  private void handleAddColumns(org.apache.hadoop.hive.metastore.api.Table hmsTable) {
    Collection<FieldSchema> addedCols =
        HiveSchemaUtil.getSchemaDiff(hmsTable.getSd().getCols(), HiveSchemaUtil.convert(icebergTable.schema()), null,
                null, false)
            .getMissingFromSecond();
    if (!addedCols.isEmpty()) {
      transaction = icebergTable.newTransaction();
      updateSchema = transaction.updateSchema();
    }
    this.sqlDefaultConstraints =
        (List<SQLDefaultConstraint>) SessionStateUtil.getResource(conf, SessionStateUtil.COLUMN_DEFAULTS).orElse(null);
    Map<String, String> defaultValues = Stream.ofNullable(sqlDefaultConstraints).flatMap(Collection::stream)
        .collect(Collectors.toMap(SQLDefaultConstraint::getColumn_name, SQLDefaultConstraint::getDefault_value));
    boolean isOrc = isOrcFileFormat(hmsTable);
    for (FieldSchema addedCol : addedCols) {
      String defaultValue = defaultValues.get(addedCol.getName());
      Type type = HiveSchemaUtil.convert(TypeInfoUtils.getTypeInfoFromTypeString(addedCol.getType()), defaultValue,
          !isOrc);
      validateUnknownType(addedCol.getName(), type);
      Literal<Object> defaultVal = Optional.ofNullable(defaultValue).filter(v -> !type.isStructType())
          .map(v -> Expressions.lit(HiveSchemaUtil.getDefaultValue(v, type))).orElse(null);
      // ORC doesn't have support for initialDefault from iceberg layer, we only need to set default for writeDefault.
      updateSchema.addColumn(addedCol.getName(), type, addedCol.getComment(), isOrc ? null : defaultVal);
      if (isOrc && defaultVal != null) {
        updateSchema.updateColumnDefault(addedCol.getName(), defaultVal);
      }
    }
    updateSchema.commit();
  }

  private void handleDropColumn(org.apache.hadoop.hive.metastore.api.Table hmsTable) {
    List<FieldSchema> hmsCols = hmsTable.getSd().getCols();
    List<FieldSchema> icebergCols = HiveSchemaUtil.convert(icebergTable.schema());

    List<FieldSchema> removedCols =
        HiveSchemaUtil.getSchemaDiff(icebergCols, hmsCols, null, null, false).getMissingFromSecond();
    if (removedCols.isEmpty()) {
      return;
    }

    Preconditions.checkArgument(hasWritableColumn(HiveSchemaUtil.convert(hmsCols)),
        "Cannot drop column '%s': the table would be left with only columns of type unknown",
        removedCols.getFirst().getName());
    checkNoLiveSpecPartitionsOn(List.of(removedCols.getFirst()));

    transaction = icebergTable.newTransaction();
    transaction.updateSchema().deleteColumn(removedCols.getFirst().getName()).commit();
    LOG.info("handleDropColumn: Dropping the following column for Iceberg table {}, col: {}", hmsTable.getTableName(),
        removedCols);
  }

  /**
   * Refuses to drop a column that the current partition spec holds a void field on, or that an older partition spec
   * partitions on while files of that spec are live.
   */
  private void checkNoLiveSpecPartitionsOn(List<FieldSchema> droppedCols) {
    PartitionSpec currentSpec = icebergTable.spec();
    Schema schema = icebergTable.schema();
    // read the manifests only once an older spec turns out to partition on a dropped column
    Supplier<Set<Integer>> liveSpecs = Suppliers.memoize(() -> IcebergTableUtil.liveSpecIds(icebergTable));
    for (FieldSchema col : droppedCols) {
      int sourceId = schema.caseInsensitiveFindField(col.getName()).fieldId();
      Preconditions.checkArgument(
          currentSpec.fields().stream().noneMatch(f -> f.sourceId() == sourceId && f.transform().isVoid()),
          "Cannot drop column '%s': the current partition spec still holds a void field on it, " +
              "which a format version 1 table keeps for a removed partition field", col.getName());
      for (PartitionSpec spec : icebergTable.specs().values()) {
        if (spec.specId() != currentSpec.specId() &&
            spec.fields().stream().anyMatch(f -> f.sourceId() == sourceId && !f.transform().isVoid())) {
          Preconditions.checkArgument(!liveSpecs.get().contains(spec.specId()),
              "Cannot drop column '%s': the table still holds files of partition spec %s, which partitions on it; " +
                  "rewrite them first", col.getName(), spec.specId());
        }
      }
    }
  }

  private void handleReplaceColumns(org.apache.hadoop.hive.metastore.api.Table hmsTable) throws MetaException {
    List<FieldSchema> hmsCols = hmsTable.getSd().getCols();
    List<FieldSchema> icebergCols = HiveSchemaUtil.convert(icebergTable.schema());

    List<SQLDefaultConstraint> defaultConstraints =
        (List<SQLDefaultConstraint>) SessionStateUtil.getResource(conf, SessionStateUtil.COLUMN_DEFAULTS).orElse(null);
    Map<String, String> defaultValues = Optional.ofNullable(defaultConstraints).orElse(Collections.emptyList()).stream()
        .collect(Collectors.toMap(SQLDefaultConstraint::getColumn_name, SQLDefaultConstraint::getDefault_value));

    HiveSchemaUtil.SchemaDifference schemaDifference =
        HiveSchemaUtil.getSchemaDiff(hmsCols, icebergCols, icebergTable.schema(), defaultValues, true);

    // if there are columns dropped, let's remove them from the iceberg schema as well so we can compare the order
    if (!schemaDifference.getMissingFromFirst().isEmpty()) {
      schemaDifference.getMissingFromFirst().forEach(icebergCols::remove);
    }

    Pair<String, Optional<String>> outOfOrder = HiveSchemaUtil.getReorderedColumn(
        hmsCols, icebergCols, ImmutableMap.of());

    // limit the scope of this operation to only dropping columns
    if (!schemaDifference.getMissingFromSecond().isEmpty() || !schemaDifference.getTypeChanged().isEmpty() ||
        !schemaDifference.getCommentChanged().isEmpty() || outOfOrder != null ||
        !schemaDifference.getDefaultChanged().isEmpty()) {
      throw new MetaException("Unsupported operation to use REPLACE COLUMNS for adding a column, changing a " +
          "column type, column comment, column default or reordering columns. " +
          "Only use REPLACE COLUMNS for dropping columns. " +
          "For the other operations, consider using the ADD COLUMNS or CHANGE COLUMN commands.");
    }

    if (schemaDifference.getMissingFromFirst().isEmpty()) {
      throw new MetaException("No schema change detected from REPLACE COLUMNS operations. For rectifying any schema " +
          "mismatches between HMS and Iceberg, please consider the UPDATE COLUMNS command.");
    }

    Preconditions.checkArgument(hasWritableColumn(HiveSchemaUtil.convert(hmsCols)),
        "Cannot drop columns %s: the table would be left with only columns of type unknown",
        schemaDifference.getMissingFromFirst().stream().map(FieldSchema::getName).toList());
    checkNoLiveSpecPartitionsOn(schemaDifference.getMissingFromFirst());

    transaction = icebergTable.newTransaction();
    updateSchema = transaction.updateSchema();
    LOG.info("handleReplaceColumns: Dropping the following columns for Iceberg table {}, cols: {}",
        hmsTable.getTableName(), schemaDifference.getMissingFromFirst());
    for (FieldSchema droppedCol : schemaDifference.getMissingFromFirst()) {
      updateSchema.deleteColumn(droppedCol.getName());
    }
    updateSchema.commit();
  }

  private void handleChangeColumn(org.apache.hadoop.hive.metastore.api.Table hmsTable) throws MetaException {
    unknownTypePromotion = null;
    List<FieldSchema> hmsCols = hmsTable.getSd().getCols();
    List<FieldSchema> icebergCols = HiveSchemaUtil.convert(icebergTable.schema());
    // compute schema difference for renames, type/comment changes
    List<SQLDefaultConstraint> defaultConstraints =
        (List<SQLDefaultConstraint>) SessionStateUtil.getResource(conf, SessionStateUtil.COLUMN_DEFAULTS).orElse(null);
    Map<String, String> defaultValues = Optional.ofNullable(defaultConstraints).orElse(Collections.emptyList()).stream()
        .collect(Collectors.toMap(SQLDefaultConstraint::getColumn_name, SQLDefaultConstraint::getDefault_value));
    HiveSchemaUtil.SchemaDifference schemaDifference =
        HiveSchemaUtil.getSchemaDiff(hmsCols, icebergCols, null, null, true);
    // check column reorder (which could happen even in the absence of any rename, type or comment change)
    Map<String, String> renameMapping = ImmutableMap.of();
    if (!schemaDifference.getMissingFromSecond().isEmpty()) {
      renameMapping = ImmutableMap.of(
          schemaDifference.getMissingFromSecond().getFirst().getName(),
          schemaDifference.getMissingFromFirst().getFirst().getName());
    }
    Pair<String, Optional<String>> outOfOrder = HiveSchemaUtil.getReorderedColumn(hmsCols, icebergCols, renameMapping);

    if (!schemaDifference.isEmpty() || outOfOrder != null || !defaultValues.isEmpty()) {
      transaction = icebergTable.newTransaction();
      updateSchema = transaction.updateSchema();
    } else {
      // we should get here if the user didn't change anything about the column
      // i.e. no changes to the name, type, comment, default or order
      LOG.info("Found no difference between new and old schema for ALTER TABLE CHANGE COLUMN for" +
          " table: {}. There will be no Iceberg commit.", hmsTable.getTableName());
      return;
    }

    // case 1: column name has been renamed
    if (!schemaDifference.getMissingFromSecond().isEmpty()) {
      FieldSchema updatedField = schemaDifference.getMissingFromSecond().getFirst();
      FieldSchema oldField = schemaDifference.getMissingFromFirst().getFirst();
      updateSchema.renameColumn(oldField.getName(), updatedField.getName());

      // check if type/comment changed too
      if (!Objects.equals(oldField.getType(), updatedField.getType())) {
        updateColumnType(oldField.getName(), updatedField);
      } else if (!Objects.equals(oldField.getComment(), updatedField.getComment())) {
        updateSchema.updateColumnDoc(oldField.getName(), updatedField.getComment());
      }

    // case 2: only column type and/or comment changed
    } else if (!schemaDifference.getTypeChanged().isEmpty()) {
      FieldSchema updatedField = schemaDifference.getTypeChanged().getFirst();
      updateColumnType(updatedField.getName(), updatedField);

    // case 3: only comment changed
    } else if (!schemaDifference.getCommentChanged().isEmpty()) {
      FieldSchema updatedField = schemaDifference.getCommentChanged().getFirst();
      updateSchema.updateColumnDoc(updatedField.getName(), updatedField.getComment());
    }

    // case 4: handle any order change
    if (outOfOrder != null) {
      if (outOfOrder.second().isPresent()) {
        updateSchema.moveAfter(outOfOrder.first(), outOfOrder.second().get());
      } else {
        updateSchema.moveFirst(outOfOrder.first());
      }
    }

    // case 5: handle change of default values
    handleDefaultValues(defaultValues, renameMapping, icebergTable.schema().columns(), "");
    updateSchema.commit();

    handlePartitionRename(schemaDifference);
  }

  /**
   * Updates the default values of the fields.
   * @param defaultValues the map containing the default values.
   * @param renameMapping the rename mapping of the columns
   * @param columns the columns of the table
   * @param prefix the prefix of the columns, empty unless a filed of struct.
   */
  private void handleDefaultValues(Map<String, String> defaultValues, Map<String, String> renameMapping,
      List<Types.NestedField> columns, String prefix) {
    if (!defaultValues.isEmpty()) {
      for (Map.Entry<String, String> field : defaultValues.entrySet()) {
        String simpleName =
            renameMapping.containsKey(field.getKey()) ? renameMapping.get(field.getKey()) : field.getKey();
        String qualifiedName = prefix + simpleName;
        Type fieldType =
            columns.stream().filter(col -> col.name().equalsIgnoreCase(simpleName)).findFirst().get().type();
        if (fieldType.isStructType()) {
          Map<String, String> structDefaults =
              HiveSchemaUtil.getDefaultValuesMap(fieldType.asStructType().fields(), field.getValue());
          handleDefaultValues(structDefaults, renameMapping, fieldType.asStructType().fields(), qualifiedName + ".");
        } else {
          Object defaultValue = HiveSchemaUtil.getDefaultValue(field.getValue(), fieldType);
          updateSchema.updateColumnDefault(qualifiedName, defaultValue != null ?
              Expressions.lit(HiveSchemaUtil.getDefaultValue(field.getValue(), fieldType)) :
              null);
        }
      }
    }
  }

  private void handlePartitionRename(HiveSchemaUtil.SchemaDifference schemaDifference) {
    // in case a partition column has been renamed, spec needs to be adjusted too
    if (!schemaDifference.getMissingFromSecond().isEmpty()) {
      FieldSchema oldField = schemaDifference.getMissingFromFirst().getFirst();
      FieldSchema updatedField = schemaDifference.getMissingFromSecond().getFirst();
      if (icebergTable.spec().fields().stream().anyMatch(pf -> pf.name().equals(oldField.getName()))) {
        UpdatePartitionSpec updatePartitionSpec = transaction.updateSpec();
        updatePartitionSpec.renameField(oldField.getName(), updatedField.getName());
        updatePartitionSpec.commit();
      }
    }
  }

  private void updateColumnType(String columnName, FieldSchema updatedField) throws MetaException {
    Type.PrimitiveType newType = getPrimitiveTypeOrThrow(updatedField);
    Types.NestedField field = icebergTable.schema().findField(columnName);
    if (field != null && field.type().typeId() == Type.TypeID.UNKNOWN) {
      // UpdateSchema rejects unknown -> any type, see commitUnknownTypePromotion
      unknownTypePromotion = Pair.of(field.fieldId(), newType);
      if (!Objects.equals(field.doc(), updatedField.getComment())) {
        updateSchema.updateColumnDoc(columnName, updatedField.getComment());
      }
    } else {
      updateSchema.updateColumn(columnName, newType, updatedField.getComment());
    }
  }

  /**
   * Promotes an UNKNOWN column to the primitive type requested by ALTER TABLE CHANGE COLUMN.
   * <p>
   * The Iceberg v3 spec allows promoting unknown to any type, but Iceberg Java does not implement it yet:
   * TypeUtil.isPromotionAllowed, which UpdateSchema.updateColumn calls, rejects it
   * (https://github.com/apache/iceberg/issues/18305). Until Hive uses an Iceberg release with that fix, the new
   * schema is committed directly through the table operations, bypassing only that check. The column keeps its
   * field ID, and because UNKNOWN values are never written to data files, existing files read it as NULL. The
   * resulting metadata is the same as a native promotion would produce, so tables changed this way stay readable
   * by any engine, and this method can be replaced by UpdateSchema.updateColumn once Iceberg supports it.
   * <p>
   * The rest of the CHANGE COLUMN changes (rename, comment, reorder, defaults) are staged in a transaction that is
   * never committed itself: the promotion is applied on top of its staged metadata, and the result is committed
   * once, so the statement either applies all of its changes or none of them. On commit conflicts the changes are
   * staged again against the refreshed table, like an Iceberg transaction commit. As with any transaction that
   * changes the schema more than once, the schema staged before the promotion is also kept in the table metadata,
   * but it never becomes the current schema.
   */
  private void commitUnknownTypePromotion(org.apache.hadoop.hive.metastore.api.Table hmsTable) {
    StagedChangeColumn firstAttempt = new StagedChangeColumn(transaction, unknownTypePromotion);
    AtomicBoolean restage = new AtomicBoolean();
    try {
      commitChangeColumn(((HasTableOperations) icebergTable).operations(), () -> {
        if (!restage.getAndSet(true)) {
          return firstAttempt;
        }
        icebergTable.refresh();
        transaction = null;
        try {
          handleChangeColumn(hmsTable);
        } catch (MetaException e) {
          throw new RuntimeException(e);
        }
        return new StagedChangeColumn(transaction, unknownTypePromotion);
      });
    } finally {
      unknownTypePromotion = null;
    }
  }

  /**
   * A staged CHANGE COLUMN transaction, and the promotion of an UNKNOWN column (field ID and new type) to apply on
   * top of it, if any. The transaction is null if there is nothing to change.
   */
  record StagedChangeColumn(Transaction transaction, Pair<Integer, Type.PrimitiveType> unknownTypePromotion) {
  }

  @VisibleForTesting
  static void commitChangeColumn(TableOperations ops, Supplier<StagedChangeColumn> stage) {
    TableMetadata current = ops.current();
    Tasks.foreach(ops)
        .retry(current.propertyAsInt(TableProperties.COMMIT_NUM_RETRIES,
            TableProperties.COMMIT_NUM_RETRIES_DEFAULT))
        .exponentialBackoff(
            current.propertyAsInt(TableProperties.COMMIT_MIN_RETRY_WAIT_MS,
                TableProperties.COMMIT_MIN_RETRY_WAIT_MS_DEFAULT),
            current.propertyAsInt(TableProperties.COMMIT_MAX_RETRY_WAIT_MS,
                TableProperties.COMMIT_MAX_RETRY_WAIT_MS_DEFAULT),
            current.propertyAsInt(TableProperties.COMMIT_TOTAL_RETRY_TIME_MS,
                TableProperties.COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT),
            2.0)
        .onlyRetryOn(CommitFailedException.class)
        .run(tableOps -> {
          StagedChangeColumn staged = stage.get();
          if (staged.transaction() == null) {
            return;
          }
          BaseTransaction txn = (BaseTransaction) staged.transaction();
          TableMetadata metadata = txn.currentMetadata();
          if (staged.unknownTypePromotion() != null) {
            int fieldId = staged.unknownTypePromotion().first();
            Type.PrimitiveType newType = staged.unknownTypePromotion().second();
            Schema schema = metadata.schema();
            Types.NestedField field = schema.findField(fieldId);
            Preconditions.checkArgument(field != null && field.type().typeId() == Type.TypeID.UNKNOWN,
                "Cannot promote column with field id %s to %s: it is no longer of type unknown", fieldId, newType);
            List<Types.NestedField> columns = schema.columns().stream()
                .map(column -> column.fieldId() == fieldId ?
                    Types.NestedField.from(column).ofType(newType).build() : column)
                .toList();
            metadata = metadata.updateSchema(new Schema(columns, schema.identifierFieldIds()));
          }
          if (metadata != txn.startMetadata()) {
            tableOps.commit(txn.startMetadata(), metadata);
          }
        });
  }

  private Type.PrimitiveType getPrimitiveTypeOrThrow(FieldSchema field) throws MetaException {
    Type newType = HiveSchemaUtil.convert(TypeInfoUtils.getTypeInfoFromTypeString(field.getType()), null, true);
    if (!(newType instanceof Type.PrimitiveType)) {
      throw new MetaException(String.format("Cannot promote type of column: '%s' to a non-primitive type: %s.",
          field.getName(), newType));
    }
    return (Type.PrimitiveType) newType;
  }

  @Override
  public void preDropPartitions(org.apache.hadoop.hive.metastore.api.Table hmsTable,
      EnvironmentContext context,
      List<org.apache.commons.lang3.tuple.Pair<Integer, byte[]>> partExprs)
      throws MetaException {
    Table icebergTbl = IcebergTableUtil.getTable(conf, hmsTable);
    DeleteFiles deleteFiles = icebergTbl.newDelete();
    List<Expression> expressions = partExprs.stream().map(partExpr -> {
      ExprNodeDesc exprNodeDesc = SerializationUtilities.deserializeObjectWithTypeInformation(
          partExpr.getRight(), true);
      SearchArgument sarg = ConvertAstToSearchArg.create(conf, (ExprNodeGenericFuncDesc) exprNodeDesc);
      validatePartitionSpec(sarg, icebergTbl.spec());
      return HiveIcebergFilterFactory.generateFilterExpression(sarg);
    }).toList();
    PartitionsTable partitionsTable = (PartitionsTable) MetadataTableUtils.createMetadataTableInstance(
        icebergTbl, MetadataTableType.PARTITIONS);
    List<PartitionData> partitionList = Lists.newArrayList();
    Expression finalExpr = Expressions.alwaysFalse();
    PartitionSpec pSpec = icebergTbl.spec();
    for (Expression expr : expressions) {
      finalExpr = Expressions.or(finalExpr, expr);
    }
    ResidualEvaluator resEval = ResidualEvaluator.of(icebergTbl.spec(), finalExpr, false);
    try (CloseableIterable<FileScanTask> fileScanTasks = partitionsTable.newScan().planFiles()) {
      fileScanTasks.forEach(task -> {
        CloseableIterable<PartitionData> partitionData = CloseableIterable.transform(task.asDataTask().rows(), row -> {
          StructProjection data = row.get(0, StructProjection.class);
          return IcebergTableUtil.toPartitionData(data, pSpec.partitionType());
        });
        partitionData = CloseableIterable.filter(partitionData, pd ->
            resEval.residualFor(pd).isEquivalentTo(Expressions.alwaysTrue()));
        partitionList.addAll(Sets.newHashSet(partitionData));
      });

      Expression partitionSetFilter = Expressions.alwaysFalse();
      for (PartitionData partitionData : partitionList) {
        Expression partFilter = Expressions.alwaysTrue();

        for (int index = 0; index < pSpec.fields().size(); index++) {
          PartitionField field = icebergTbl.spec().fields().get(index);
          UnboundPredicate<Object> equal = getPartitionPredicate(partitionData, field, index, icebergTbl.schema());
          partFilter = Expressions.and(partFilter, equal);
        }
        partitionSetFilter = Expressions.or(partitionSetFilter, partFilter);
      }

      deleteFiles.deleteFromRowFilter(partitionSetFilter);
      deleteFiles.commit();
    } catch (IOException e) {
      throw new MetaException(String.format("Error while fetching the partitions due to: %s", e));
    }
  }

  @Override
  public void preDropPartitions(org.apache.hadoop.hive.metastore.api.Table hmsTable,
                                EnvironmentContext context,
                                RequestPartsSpec partsSpec) throws MetaException {
    if (partsSpec.isSetExprs()) {
      List<DropPartitionsExpr> exprs = partsSpec.getExprs();
      List<org.apache.commons.lang3.tuple.Pair<Integer, byte[]>> partExprs = Lists.newArrayList();
      for (DropPartitionsExpr expr : exprs) {
        partExprs.add(
            org.apache.commons.lang3.tuple.Pair.of(expr.getPartArchiveLevel(), expr.getExpr()));
      }
      preDropPartitions(hmsTable, context, partExprs);
    } else if (partsSpec.isSetNames()) {
      preTruncateTable(hmsTable, context, partsSpec.getNames());
    }
    context.putToProperties(ThriftHiveMetaStoreClient.SKIP_DROP_PARTITION, "true");
  }

  private static void validatePartitionSpec(SearchArgument sarg, PartitionSpec partitionSpec) {
    for (PredicateLeaf leaf : sarg.getLeaves()) {
      TransformSpec transformSpec = TransformSpec.fromStringWithColumnName(leaf.getColumnName());
      Types.NestedField column = partitionSpec.schema().findField(transformSpec.getColumnName());
      PartitionField partitionColumn = partitionSpec.fields().stream()
          .filter(pf -> pf.sourceId() == column.fieldId())
          .findFirst().get();

      if (!(partitionColumn.transform() == null && transformSpec.transformTypeString() == null) &&
          !partitionColumn.transform().toString().equalsIgnoreCase(transformSpec.transformTypeString())) {
        throw new UnsupportedOperationException(
            "Invalid transform for column: " + transformSpec.getColumnName() +
                " Expected: " + partitionColumn.transform() +
                " Found: " + transformSpec.getTransformType());
      }
    }
  }

  private static UnboundPredicate<Object> getPartitionPredicate(PartitionData partitionData, PartitionField field,
      int index, Schema schema) {
    String columName = schema.findField(field.sourceId()).name();
    TransformSpec transformSpec = TransformSpec.fromString(field.transform().toString(), columName);

    UnboundTerm<Object> partitionColumn = SchemaUtils.toTerm(transformSpec);
    return Expressions.equal(partitionColumn, partitionData.get(index, Object.class));
  }

  private static class PreAlterTableProperties {
    private String tableLocation;
    private String format;
    private Schema schema;
    private PartitionSpec spec;
    private List<FieldSchema> partitionKeys;
    private PartitionSpecProxy partitionSpecProxy;
  }

}
