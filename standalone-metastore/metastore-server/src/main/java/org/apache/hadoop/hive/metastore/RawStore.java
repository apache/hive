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

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.api.AggrStats;
import org.apache.hadoop.hive.metastore.api.AllTableConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.AlreadyExistsException;
import org.apache.hadoop.hive.metastore.api.Catalog;
import org.apache.hadoop.hive.metastore.api.CheckConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsDesc;
import org.apache.hadoop.hive.metastore.api.CreationMetadata;
import org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.DataConnector;
import org.apache.hadoop.hive.metastore.api.AddPackageRequest;
import org.apache.hadoop.hive.metastore.api.DefaultConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.DropPackageRequest;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.FileMetadataExprType;
import org.apache.hadoop.hive.metastore.api.ForeignKeysRequest;
import org.apache.hadoop.hive.metastore.api.GetPackageRequest;
import org.apache.hadoop.hive.metastore.api.GetProjectionsSpec;
import org.apache.hadoop.hive.metastore.api.Function;
import org.apache.hadoop.hive.metastore.api.GetPartitionsFilterSpec;
import org.apache.hadoop.hive.metastore.api.GetReplicationMetricsRequest;
import org.apache.hadoop.hive.metastore.api.HiveObjectPrivilege;
import org.apache.hadoop.hive.metastore.api.HiveObjectRef;
import org.apache.hadoop.hive.metastore.api.ISchema;
import org.apache.hadoop.hive.metastore.api.ISchemaName;
import org.apache.hadoop.hive.metastore.api.InvalidInputException;
import org.apache.hadoop.hive.metastore.api.InvalidObjectException;
import org.apache.hadoop.hive.metastore.api.InvalidOperationException;
import org.apache.hadoop.hive.metastore.api.InvalidPartitionException;
import org.apache.hadoop.hive.metastore.api.ListPackageRequest;
import org.apache.hadoop.hive.metastore.api.ListStoredProcedureRequest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.NotNullConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.metastore.api.NotificationEventRequest;
import org.apache.hadoop.hive.metastore.api.NotificationEventResponse;
import org.apache.hadoop.hive.metastore.api.NotificationEventsCountRequest;
import org.apache.hadoop.hive.metastore.api.NotificationEventsCountResponse;
import org.apache.hadoop.hive.metastore.api.Package;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionEventType;
import org.apache.hadoop.hive.metastore.api.PartitionValuesResponse;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.PrincipalPrivilegeSet;
import org.apache.hadoop.hive.metastore.api.PrincipalType;
import org.apache.hadoop.hive.metastore.api.PrivilegeBag;
import org.apache.hadoop.hive.metastore.api.ReplicationMetricList;
import org.apache.hadoop.hive.metastore.api.Role;
import org.apache.hadoop.hive.metastore.api.RolePrincipalGrant;
import org.apache.hadoop.hive.metastore.api.RuntimeStat;
import org.apache.hadoop.hive.metastore.api.SQLAllTableConstraints;
import org.apache.hadoop.hive.metastore.api.SQLCheckConstraint;
import org.apache.hadoop.hive.metastore.api.SQLDefaultConstraint;
import org.apache.hadoop.hive.metastore.api.SQLForeignKey;
import org.apache.hadoop.hive.metastore.api.SQLNotNullConstraint;
import org.apache.hadoop.hive.metastore.api.SQLPrimaryKey;
import org.apache.hadoop.hive.metastore.api.SQLUniqueConstraint;
import org.apache.hadoop.hive.metastore.api.ScheduledQuery;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryKey;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryMaintenanceRequest;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryPollRequest;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryPollResponse;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryProgressInfo;
import org.apache.hadoop.hive.metastore.api.SchemaVersion;
import org.apache.hadoop.hive.metastore.api.SchemaVersionDescriptor;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StoredProcedure;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.TableMeta;
import org.apache.hadoop.hive.metastore.api.Type;
import org.apache.hadoop.hive.metastore.api.UniqueConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.UnknownDBException;
import org.apache.hadoop.hive.metastore.api.UnknownPartitionException;
import org.apache.hadoop.hive.metastore.api.UnknownTableException;
import org.apache.hadoop.hive.metastore.api.TableParamsUpdate;
import org.apache.hadoop.hive.metastore.api.WMFullResourcePlan;
import org.apache.hadoop.hive.metastore.api.WMMapping;
import org.apache.hadoop.hive.metastore.api.WMNullablePool;
import org.apache.hadoop.hive.metastore.api.WMNullableResourcePlan;
import org.apache.hadoop.hive.metastore.api.WMPool;
import org.apache.hadoop.hive.metastore.api.WMResourcePlan;
import org.apache.hadoop.hive.metastore.api.WMTrigger;
import org.apache.hadoop.hive.metastore.api.WMValidateResourcePlanResponse;
import org.apache.hadoop.hive.metastore.api.WriteEventInfo;
import org.apache.hadoop.hive.metastore.client.builder.GetPartitionsArgs;
import org.apache.hadoop.hive.metastore.metastore.iface.ColStatsStore;
import org.apache.hadoop.hive.metastore.metastore.iface.ConstraintStore;
import org.apache.hadoop.hive.metastore.metastore.iface.TokenStore;
import org.apache.hadoop.hive.metastore.metastore.iface.WMStore;
import org.apache.hadoop.hive.metastore.model.MDatabase;
import org.apache.hadoop.hive.metastore.model.MPartition;
import org.apache.hadoop.hive.metastore.model.MTable;
import org.apache.hadoop.hive.metastore.properties.PropertyStore;
import org.apache.hadoop.hive.metastore.metastore.iface.NotificationStore;
import org.apache.hadoop.hive.metastore.metastore.iface.PrivilegeStore;
import org.apache.hadoop.hive.metastore.metastore.iface.TableStore;
import org.apache.hadoop.hive.metastore.utils.MetaStoreServerUtils.ColStatsObjWithSourceInfo;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.apache.thrift.TException;

/**
 * NOTE: Please don't add new methods into this class if we have the corresponding iface in metastore package,
 * use "rawstore.unwrap(iface).newMethod(...)" to call the new method instead.
 * In the future, this RawStore will only act as a bridge over different ifaces defined in metastore package.
 */
public interface RawStore extends Configurable {
  /***
   * Annotation to skip retries
   */
  @Target(value = ElementType.METHOD)
  @Retention(value = RetentionPolicy.RUNTIME)
  @interface CanNotRetry {
  }

  void shutdown();

  /**
   * Opens a new one or the one already created. Every call of this function must
   * have corresponding commit or rollback function call.
   *
   * @return an active transaction
   */
  boolean openTransaction();

  /**
   * if this is the commit of the first open call then an actual commit is
   * called.
   *
   * @return true or false
   */
  @CanNotRetry
  boolean commitTransaction();

  boolean isActiveTransaction();

  /**
   * Rolls back the current transaction if it is active
   */
  @CanNotRetry
  void rollbackTransaction();

  /**
   * Create a new catalog.
   * @param cat Catalog to create.
   * @throws MetaException if something goes wrong, usually in storing it to the database.
   */
  void createCatalog(Catalog cat) throws MetaException;

  /**
   * Alter an existing catalog.  Only description and location can be changed, and the change of
   * location is for internal use only.
   * @param catName name of the catalog to alter.
   * @param cat new version of the catalog.
   * @throws MetaException something went wrong, usually in the database.
   * @throws InvalidOperationException attempt to change something about the catalog that is not
   * changeable, like the name.
   */
  void alterCatalog(String catName, Catalog cat) throws MetaException, InvalidOperationException;

  /**
   * Get a catalog.
   * @param catalogName name of the catalog.
   * @return The catalog.
   * @throws NoSuchObjectException no catalog of this name exists.
   * @throws MetaException if something goes wrong, usually in reading it from the database.
   */
  Catalog getCatalog(String catalogName) throws NoSuchObjectException, MetaException;

  /**
   * Get all the catalogs.
   * @return list of names of all catalogs in the system
   */
  List<String> getCatalogs();

  /**
   * Drop a catalog.  The catalog must be empty.
   * @param catalogName name of the catalog to drop.
   * @throws NoSuchObjectException no catalog of this name exists.
   * @throws MetaException could mean the catalog isn't empty, could mean general database error.
   */
  void dropCatalog(String catalogName) throws NoSuchObjectException, MetaException;

  /**
   * Create a database.
   * @param db database to create.
   * @throws InvalidObjectException not sure it actually ever throws this.
   * @throws MetaException if something goes wrong, usually in writing it to the database.
   */
  void createDatabase(Database db)
      throws InvalidObjectException, MetaException;

  /**
   * Get a database.
   * @param catalogName catalog the database is in.
   * @param name name of the database.
   * @return the database.
   * @throws NoSuchObjectException if no such database exists.
   */
  Database getDatabase(String catalogName, String name)
      throws NoSuchObjectException;

  /**
   * Drop a database.
   * @param catalogName catalog the database is in.
   * @param dbname name of the database.
   * @return true if the database was dropped, pretty much always returns this if it returns.
   * @throws NoSuchObjectException no database in this catalog of this name to drop
   * @throws MetaException something went wrong, usually with the database.
   */
  boolean dropDatabase(String catalogName, String dbname)
      throws NoSuchObjectException, MetaException;

  /**
   * Alter a database.
   * @param catalogName name of the catalog the database is in.
   * @param dbname name of the database to alter
   * @param db new version of the database.  This should be complete as it will fully replace the
   *          existing db object.
   * @return true if the change succeeds, could fail due to db constraint violations.
   * @throws NoSuchObjectException no database of this name exists to alter.
   * @throws MetaException something went wrong, usually with the database.
   */
  boolean alterDatabase(String catalogName, String dbname, Database db)
      throws NoSuchObjectException, MetaException;

  /**
   * Get all database in a catalog having names that match a pattern.
   * @param catalogName name of the catalog to search for databases in
   * @param pattern pattern names should match
   * @return list of matching database names.
   * @throws MetaException something went wrong, usually with the database.
   */
  List<String> getDatabases(String catalogName, String pattern) throws MetaException;

  /**
   * Get names of all the databases in a catalog.
   * @param catalogName name of the catalog to search for databases in
   * @return list of names of all databases in the catalog
   * @throws MetaException something went wrong, usually with the database.
   */
  List<String> getAllDatabases(String catalogName) throws MetaException;

  /**
   * Get all database objects in a catalog having names that match a pattern.
   *
   * @param catalogName name of the catalog to search for databases in
   * @param pattern     pattern that database names should match
   * @return list of {@link Database} objects that match the pattern in the given catalog
   * @throws MetaException something went wrong, usually with the database
   */
  List<Database> getDatabaseObjects(String catalogName, String pattern) throws MetaException;

  /**
   * Create a dataconnector.
   * @param dataConnector dataconnector to create.
   * @throws InvalidObjectException not sure it actually ever throws this.
   * @throws MetaException if something goes wrong, usually in writing it to the dataconnector.
   */
  void createDataConnector(DataConnector dataConnector)
      throws InvalidObjectException, MetaException;

  /**
   * Drop a dataconnector.
   * @param dcName name of the dataconnector.
   * @return true if the database was dropped, pretty much always returns this if it returns.
   * @throws NoSuchObjectException no database in this catalog of this name to drop
   * @throws MetaException something went wrong, usually with the database.
   */
  boolean dropDataConnector(String dcName)
      throws NoSuchObjectException, MetaException;

  /**
   * Alter a dataconnector.
   * @param dcName name of the dataconnector to alter
   * @param connector new version of the dataconnector.  This should be complete as it will fully replace the
   *          existing db object.
   * @return true if the change succeeds, false otherwise.
   * @throws NoSuchObjectException no dataconnector of this name exists to alter.
   * @throws MetaException something went wrong, usually with the backend HMSDB.
   */
  boolean alterDataConnector(String dcName, DataConnector connector)
      throws NoSuchObjectException, MetaException;

  /**
   * Get the dataconnector with a given name, if exists.
   * @param dcName pattern names should match
   * @return DataConnector object.
   * @throws NoSuchObjectException something went wrong, usually with the database.
   */
  DataConnector getDataConnector(String dcName) throws NoSuchObjectException;

  /**
   * Get names of all the databases in a catalog.
   * @return list of names of all dataconnectors
   * @throws MetaException something went wrong, usually with the database.
   */
  List<String> getAllDataConnectorNames() throws MetaException;

  boolean createType(Type type);

  Type getType(String typeName);

  boolean dropType(String typeName);

  default void createTable(Table tbl) throws InvalidObjectException,
      MetaException {
    unwrap(TableStore.class).createTable(tbl);
  }

  /**
   * Drop a table.
   * @param catalogName catalog the table is in
   * @param dbName database the table is in
   * @param tableName table name
   * @return true if the table was dropped
   * @throws MetaException something went wrong, usually in the RDBMS or storage
   * @throws NoSuchObjectException No table of this name
   * @throws InvalidObjectException Don't think this is ever actually thrown
   * @throws InvalidInputException Don't think this is ever actually thrown
   */
  default boolean dropTable(String catalogName, String dbName, String tableName)
      throws MetaException, NoSuchObjectException, InvalidObjectException, InvalidInputException {
    return unwrap(TableStore.class).dropTable(new TableName(catalogName, dbName, tableName));
  }

  /**
   * Drop all partitions from the table, and return the partition's location that not a child of baseLocationToNotShow,
   * when the baseLocationToNotShow is not null.
   * @param table the table to drop partitions from
   * @param baseLocationToNotShow Partition locations which are child of this path are omitted
   * @param message postgres of this drop
   * @return list of partition locations outside baseLocationToNotShow
   * @throws MetaException something went wrong, usually in the RDBMS or storage
   * @throws InvalidInputException unable to drop all partitions due to the invalid input
   */
  default List<String> dropAllPartitionsAndGetLocations(TableName table, String baseLocationToNotShow, AtomicReference<String> message)
      throws MetaException, InvalidInputException, NoSuchObjectException, InvalidObjectException {
    return unwrap(TableStore.class).dropAllPartitionsAndGetLocations(table, baseLocationToNotShow, message);
  }

  /**
   * Get a table object.
   * @param catalogName catalog the table is in.
   * @param dbName database the table is in.
   * @param tableName table name.
   * @return table object, or null if no such table exists (wow it would be nice if we either
   * consistently returned null or consistently threw NoSuchObjectException).
   * @throws MetaException something went wrong in the RDBMS
   */
  default Table getTable(String catalogName, String dbName, String tableName) throws MetaException {
    return getTable(catalogName, dbName, tableName, null, -1);
  }

  /**
   * Get a table object.
   * @param catalogName catalog the table is in.
   * @param dbName database the table is in.
   * @param tableName table name.
   * @param writeIdList string format of valid writeId transaction list
   * @return table object, or null if no such table exists (wow it would be nice if we either
   * consistently returned null or consistently threw NoSuchObjectException).
   * @throws MetaException something went wrong in the RDBMS
   */
  default Table getTable(String catalogName, String dbName, String tableName,
                 String writeIdList) throws MetaException {
    return getTable(catalogName, dbName, tableName, writeIdList, -1);
  }

  /**
   * Get a table object.
   * @param catalogName catalog the table is in.
   * @param dbName database the table is in.
   * @param tableName table name.
   * @param writeIdList string format of valid writeId transaction list
   * @return table object, or null if no such table exists (wow it would be nice if we either
   * consistently returned null or consistently threw NoSuchObjectException).
   * @throws MetaException something went wrong in the RDBMS
   */
  default Table getTable(String catalogName, String dbName, String tableName,
      String writeIdList, long tableId) throws MetaException {
    return unwrap(TableStore.class).getTable(new TableName(catalogName, dbName, tableName), writeIdList, tableId);
  }

  /**
   * Add a partition.
   * @param part partition to add
   * @return true if the partition was successfully added.
   * @throws InvalidObjectException the provided partition object is not valid.
   * @throws MetaException error writing to the RDBMS.
   */
  default boolean addPartition(Partition part)
      throws InvalidObjectException, MetaException {
    String catName = part.getCatName() == null ?
        MetaStoreUtils.getDefaultCatalog(getConf()) : part.getCatName();
    return unwrap(TableStore.class)
        .addPartitions(new TableName(catName, part.getDbName(), part.getTableName()), Arrays.asList(part));
  }

  /**
   * Add a list of partitions to a table.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param parts list of partitions to be added.
   * @return true if the operation succeeded.
   * @throws InvalidObjectException never throws this AFAICT
   * @throws MetaException the partitions don't belong to the indicated table or error writing to
   * the RDBMS.
   */
  default boolean addPartitions(String catName, String dbName, String tblName, List<Partition> parts)
      throws InvalidObjectException, MetaException {
    return unwrap(TableStore.class).addPartitions(new TableName(catName, dbName, tblName), parts);
  }

  /**
   * Get a partition.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tableName table name.
   * @param part_vals partition values for this table.
   * @return the partition.
   * @throws MetaException error reading from RDBMS.
   * @throws NoSuchObjectException no partition matching this specification exists.
   */
  default Partition getPartition(String catName, String dbName, String tableName,
      List<String> part_vals) throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).getPartition(new TableName(catName, dbName, tableName), part_vals, null);
  }
  /**
   * Get a partition.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tableName table name.
   * @param part_vals partition values for this table.
   * @param writeIdList string format of valid writeId transaction list
   * @return the partition.
   * @throws MetaException error reading from RDBMS.
   * @throws NoSuchObjectException no partition matching this specification exists.
   */
  default Partition getPartition(String catName, String dbName, String tableName,
                         List<String> part_vals,
                         String writeIdList)
      throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).getPartition(new TableName(catName, dbName, tableName), part_vals, writeIdList);
  }

  /**
   * Check whether a partition exists.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tableName table name.
   * @param partKeys list of partition keys used to generate the partition name.
   * @param part_vals list of partition values.
   * @return true if the partition exists, false otherwise.
   * @throws MetaException failure reading RDBMS
   * @throws NoSuchObjectException this is never thrown.
   */
  @Deprecated
  default boolean doesPartitionExist(String catName, String dbName, String tableName,
      List<FieldSchema> partKeys, List<String> part_vals)
      throws MetaException, NoSuchObjectException {
    throw new UnsupportedOperationException();
  }

  /**
   * Drop a partition.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tableName table name.
   * @param partName partition name.
   * @return true if the partition was dropped.
   * @throws MetaException Error accessing the RDBMS.
   * @throws NoSuchObjectException no partition matching this description exists
   * @throws InvalidObjectException error dropping the statistics for the partition
   * @throws InvalidInputException error dropping the statistics for the partition
   */
  default boolean dropPartition(String catName, String dbName, String tableName, String partName)
      throws MetaException, NoSuchObjectException, InvalidObjectException, InvalidInputException {
    return unwrap(TableStore.class).dropPartitions(new TableName(catName, dbName, tableName), Arrays.asList(partName));
  }

  /**
   * Get some or all partitions for a table.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tableName table name
   * @param args additional arguments for getting partitions
   * @return list of partitions
   * @throws MetaException error access the RDBMS.
   * @throws NoSuchObjectException no such table exists
   */
  default List<Partition> getPartitions(String catName, String dbName, String tableName,
      GetPartitionsArgs args) throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).getPartitions(new TableName(catName, dbName, tableName), args);
  }

  /**
   * Get the location for every partition of a given table. If a partition location is a child of
   * baseLocationToNotShow then the partitionName is returned, but the only null location is
   * returned.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param baseLocationToNotShow Partition locations which are child of this path are omitted, and
   *     null value returned instead.
   * @param max The maximum number of partition locations returned, or -1 for all
   * @return The map of the partitionName, location pairs
   */
  default Map<String, String> getPartitionLocations(String catName, String dbName, String tblName,
      String baseLocationToNotShow, int max) {
    return unwrap(TableStore.class).getPartitionLocations(new TableName(catName, dbName, tblName), baseLocationToNotShow, max);
  }

  /**
   * Alter a table.
   * @param catName catalog the table is in.
   * @param dbname database the table is in.
   * @param name name of the table.
   * @param newTable New table object.  Which parts of the table can be altered are
   *                 implementation specific.
   * @return
   * @throws InvalidObjectException The new table object is invalid.
   * @throws MetaException something went wrong, usually in the RDBMS or storage.
   */
  default Table alterTable(String catName, String dbname, String name, Table newTable,
      String queryValidWriteIds)
      throws InvalidObjectException, MetaException {
    return unwrap(TableStore.class).alterTable(new TableName(catName, dbname, name), newTable, queryValidWriteIds);
  }

  /**
   * Update creation metadata for a materialized view.
   * @param catName catalog name.
   * @param dbname database name.
   * @param tablename table name.
   * @param cm new creation metadata
   * @throws MetaException error accessing the RDBMS.
   */
  default void updateCreationMetadata(String catName, String dbname, String tablename, CreationMetadata cm)
      throws MetaException {
    unwrap(TableStore.class).updateCreationMetadata(new TableName(catName, dbname, tablename), cm);
  }

  /**
   * Get table names that match a pattern.
   * @param catName catalog to search in
   * @param dbName database to search in
   * @param pattern pattern to match
   * @return list of table names, if any
   * @throws MetaException failure in querying the RDBMS
   */
  default List<String> getTables(String catName, String dbName, String pattern)
      throws MetaException {
    return unwrap(TableStore.class).getTables(catName, dbName, pattern, null, -1);
  }

  /**
   * Get table names that match a pattern.
   * @param catName catalog to search in
   * @param dbName database to search in
   * @param pattern pattern to match
   * @param tableType type of table to look for
   * @param limit Maximum number of tables to return (undeterministic set)
   * @return list of table names, if any
   * @throws MetaException failure in querying the RDBMS
   */
  default List<String> getTables(String catName, String dbName, String pattern, TableType tableType, int limit)
      throws MetaException {
    return unwrap(TableStore.class).getTables(catName, dbName, pattern, tableType, limit);
  }

  /**
   * Retrieve all materialized views.
   * @return all materialized views in a catalog
   * @throws MetaException error querying the RDBMS
   */
  default List<Table> getAllMaterializedViewObjectsForRewriting(String catName)
      throws MetaException {
    return unwrap(TableStore.class).getAllMaterializedViewObjectsForRewriting(catName);
  }

  /**
   * Get list of materialized views in a database.
   * @param catName catalog name
   * @param dbName database name
   * @return names of all materialized views in the database
   * @throws MetaException error querying the RDBMS
   * @throws NoSuchObjectException no such database
   */
 default List<String> getMaterializedViewsForRewriting(String catName, String dbName)
      throws MetaException, NoSuchObjectException {
   return unwrap(TableStore.class).getMaterializedViewsForRewriting(catName, dbName);
 }

  /**

   * @param catName catalog name to search in. Search must be confined to one catalog.
   * @param dbNames databases to search in.
   * @param tableNames names of tables to select.
   * @param tableTypes types of tables to look for.
   * @return list of matching table meta information.
   * @throws MetaException failure in querying the RDBMS.
   */
  default List<TableMeta> getTableMeta(String catName, String dbNames, String tableNames,
                               List<String> tableTypes) throws MetaException {
    return unwrap(TableStore.class).getTableMeta(catName, dbNames, tableNames, tableTypes);
  }

  /**
   * @param catName catalog name
   * @param dbname
   *        The name of the database from which to retrieve the tables
   * @param tableNames
   *        The names of the tables to retrieve.
   * @return A list of the tables retrievable from the database
   *          whose names are in the list tableNames.
   *         If there are duplicate names, only one instance of the table will be returned
   * @throws MetaException failure in querying the RDBMS.
   */
 default List<Table> getTableObjectsByName(String catName, String dbname, List<String> tableNames)
      throws MetaException, UnknownDBException {
    return unwrap(TableStore.class).getTableObjectsByName(catName, dbname, tableNames, null, null);
  }

  /**
   * Multi-table table-parameter update.
   * @param updates updates to apply.
   */
  default void updateTableParams(List<Map.Entry<TableParamsUpdate, Table>> updates) throws MetaException, NoSuchObjectException {
    unwrap(TableStore.class).updateTableParams(updates);
  }


  /**
   * @param catName catalog name
   * @param dbname
   *        The name of the database from which to retrieve the tables
   * @param tableNames
   *        The names of the tables to retrieve.
   * @param projectionSpec
   *        Projection Specification containing the columns that need to be returned.
   * @return A list of the tables retrievable from the database
   *          whose names are in the list tableNames.
   *         If there are duplicate names, only one instance of the table will be returned
   * @throws MetaException failure in querying the RDBMS.
   */
  default List<Table> getTableObjectsByName(String catName, String dbname, List<String> tableNames,
                                    GetProjectionsSpec projectionSpec, String tablePattern) throws MetaException, UnknownDBException {
    return unwrap(TableStore.class).getTableObjectsByName(catName, dbname, tableNames, projectionSpec, tablePattern);
  }

  /**
   * Get all tables in a database.
   * @param catName catalog name.
   * @param dbName database name.
   * @return list of table names
   * @throws MetaException failure in querying the RDBMS.
   */
  default List<String> getAllTables(String catName, String dbName) throws MetaException {
    return unwrap(TableStore.class).getTables(catName, dbName, null, null, -1);
  }

  /**
   * Gets a list of tables based on a filter string and filter type.
   * @param catName catalog name
   * @param dbName
   *          The name of the database from which you will retrieve the table names
   * @param filter
   *          The filter string
   * @param max_tables
   *          The maximum number of tables returned
   * @return  A list of table names that match the desired filter
   * @throws MetaException
   * @throws UnknownDBException
   */
  default List<String> listTableNamesByFilter(String catName, String dbName, String filter,
                                      short max_tables) throws MetaException, UnknownDBException {
    return unwrap(TableStore.class).listTableNamesByFilter(catName, dbName, filter, max_tables);
  }

  /**
   * Get a partial or complete list of names for partitions of a table.
   * @param catName catalog name.
   * @param db_name database name.
   * @param tbl_name table name.
   * @param max_parts maximum number of partitions to retrieve, -1 for all.
   * @return list of partition names.
   * @throws MetaException there was an error accessing the RDBMS
   */
  default List<String> listPartitionNames(String catName, String db_name,
      String tbl_name, short max_parts) throws MetaException {
    try {
      return unwrap(TableStore.class).listPartitionNames(new TableName(catName, db_name, tbl_name),
          null, null, null, null, max_parts);
    } catch (NoSuchObjectException nse) {
      // In case of NoSuchObjectException, this method returns an empty list to
      // take care of the old clients.
      return Collections.emptyList();
    }
  }

  /**
   * Get a partial or complete list of names for partitions of a table.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param defaultPartName default partition name.
   * @param exprBytes expression for filtering resulting list, serialized from ExprNodeDesc.
   * @param order ordered the resulting list.
   * @param maxParts maximum number of partitions to retrieve, -1 for all.
   * @return list of partition names.
   * @throws MetaException there was an error accessing the RDBMS
   */
  default List<String> listPartitionNames(String catName, String dbName, String tblName,
      String defaultPartName, byte[] exprBytes, String order,
      int maxParts) throws MetaException, NoSuchObjectException {
    return listPartitionNames(catName, dbName, tblName, defaultPartName, exprBytes, null, order, maxParts);
  }

  /**
   * Get a partial or complete list of names for partitions of a table.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param defaultPartName default partition name.
   * @param exprBytes expression for filtering resulting list, a UTF-8 filter string or a serialized ExprNodeDesc
   *                  of a legacy client.
   * @param exprIsUtf8 how exprBytes is encoded: true for a UTF-8 filter string, null or false for a serialized
   *                   expression.
   * @param order ordered the resulting list.
   * @param maxParts maximum number of partitions to retrieve, -1 for all.
   * @return list of partition names.
   * @throws MetaException there was an error accessing the RDBMS
   */
  default List<String> listPartitionNames(String catName, String dbName, String tblName,
      String defaultPartName, byte[] exprBytes, Boolean exprIsUtf8, String order,
      int maxParts) throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).listPartitionNames(new TableName(catName, dbName, tblName),
        defaultPartName, exprBytes, exprIsUtf8, order, maxParts);
  }

  /**
   * Get partition names with a filter. This is a portion of the SQL where clause.
   * @param catName catalog name
   * @param dbName database name
   * @param tblName table name
   * @param args additional arguments for getting partition names
   * @return list of partition names matching the criteria
   * @throws MetaException Error accessing the RDBMS or processing the filter.
   * @throws NoSuchObjectException no such table.
   */
  default List<String> listPartitionNamesByFilter(String catName, String dbName, String tblName,
      GetPartitionsArgs args) throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).listPartitionNamesByFilter(new TableName(catName, dbName, tblName), args);
  }

  /**
   * Get a list of partition values as one big struct.
   * @param catName catalog name.
   * @param db_name database name.
   * @param tbl_name table name.
   * @param cols partition key columns
   * @param applyDistinct whether to apply distinct to the list
   * @param filter filter to apply to the partition names
   * @param ascending whether to put in ascending order
   * @param order whether to order
   * @param maxParts maximum number of parts to return, or -1 for all
   * @return struct with all of the partition value information
   * @throws MetaException error access the RDBMS
   */
  default PartitionValuesResponse listPartitionValues(String catName, String db_name, String tbl_name,
                                              List<FieldSchema> cols, boolean applyDistinct, String filter, boolean ascending,
                                              List<FieldSchema> order, long maxParts) throws MetaException {
    return unwrap(TableStore.class).listPartitionValues(new TableName(catName, db_name, tbl_name),
        cols, applyDistinct, filter, ascending, order, maxParts);
  }

  /**
   * Alter a partition.
   * @param catName catalog name.
   * @param db_name database name.
   * @param tbl_name table name.
   * @param part_vals partition values that describe the partition.
   * @param new_part new partition object.  This should be a complete copy of the old with
   *                 changes values, not just the parts to update.
   * @return
   * @throws InvalidObjectException No such partition.
   * @throws MetaException error accessing the RDBMS.
   */
  default Partition alterPartition(String catName, String db_name, String tbl_name, List<String> part_vals,
      Partition new_part, String queryValidWriteIds)
          throws InvalidObjectException, MetaException {
    return unwrap(TableStore.class).alterPartition(new TableName(catName, db_name, tbl_name), part_vals, new_part, queryValidWriteIds);
  }

  /**
   * Alter a set of partitions.
   * @param catName catalog name.
   * @param db_name database name.
   * @param tbl_name table name.
   * @param part_vals_list list of list of partition values.  Each outer list describes one
   *                       partition (with its list of partition values).
   * @param new_parts list of new partitions.  The order must match the old partitions described in
   *                  part_vals_list.  Each of these should be a complete copy of the new
   *                  partition, not just the pieces to update.
   * @param writeId write id of the transaction for the table
   * @param queryValidWriteIds valid write id list of the transaction on the current table
   * @return
   * @throws InvalidObjectException One of the indicated partitions does not exist.
   * @throws MetaException error accessing the RDBMS.
   */
  default List<Partition> alterPartitions(String catName, String db_name, String tbl_name,
      List<List<String>> part_vals_list, List<Partition> new_parts, long writeId,
      String queryValidWriteIds)
      throws InvalidObjectException, MetaException {
    return unwrap(TableStore.class).alterPartitions(new TableName(catName, db_name, tbl_name),
        part_vals_list, new_parts, writeId, queryValidWriteIds);
  }

  /**
   * Get partitions with a filter.  This is a portion of the SQL where clause.
   * @param catName catalog name
   * @param dbName database name
   * @param tblName table name
   * @param args additional arguments for getting partitions
   * @return list of partition objects matching the criteria
   * @throws MetaException Error accessing the RDBMS or processing the filter.
   * @throws NoSuchObjectException no such table.
   */
  default List<Partition> getPartitionsByFilter(
      String catName, String dbName, String tblName, GetPartitionsArgs args)
      throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).getPartitionsByFilter(new TableName(catName, dbName, tblName), args);
  }

  /**
   * Generic Partition request API, providing different kinds of filtering and controlling output.
   *
   * @param table          table for which whose partitions are requested
   *                       * @param table table for which partitions are requested
   * @param projectionSpec the projection spec from the <code>GetPartitionsRequest</code>
   *                       This projection spec includes a fieldList which represents the fields which must be returned.
   *                       Any other field which is not in the fieldList may be unset in the returned
   *                       partitions (it is up to the implementation to decide whether it chooses to
   *                       include or exclude such fields). E.g. setting the field list to <em>sd.location</em>,
   *                       <em>serdeInfo.name</em>, <em>sd.cols.name</em>, <em>sd.cols.type</em> will
   *                       return partitions which will have location field set in the storage descriptor.
   *                       Also the serdeInf in the returned storage descriptor will only have name field
   *                       set. This applies to multi-valued fields as well like sd.cols, so in the
   *                       example above only name and type fields will be set for <em>sd.cols</em>.
   *                       If the <em>fieldList</em> is empty or not present, all the fields will be set.
   *                       Additionally, it also includes a includeParamKeyPattern and excludeParamKeyPattern
   *                       which is a SQL-92 compliant regex pattern to include or exclude parameters. The paramKeyPattern
   *                       supports _ or % wildcards which represent one character and 0 or more characters respectively
   * @param filterSpec     The filter spec from <code>GetPartitionsRequest</code> which includes the filter mode
   *                       and the list of filter strings. The filter mode could be BY_NAMES, BY_VALUES or BY_EXPR
   *                       to filter by partition names, partition values or expression. The filter strings are provided
   *                       in the list of filters within the filterSpec. When more than one filters are provided in the list
   *                       they are logically AND together
   * @return List of matching partitions which which may be partially filled according to fieldList.
   * @throws MetaException         in case of errors
   * @throws NoSuchObjectException when table isn't found
   */
  default List<Partition> getPartitionSpecsByFilterAndProjection(Table table,
                                                         GetProjectionsSpec projectionSpec, GetPartitionsFilterSpec filterSpec)
      throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).getPartitionSpecsByFilterAndProjection(table, projectionSpec, filterSpec);
  }

  /**
   * Get partitions using an already parsed expression.
   * @param catName catalog name.
   * @param dbName database name
   * @param tblName table name
   * @param args additional arguments for getting partitions
   * @return true if the result contains unknown partitions.
   * @throws TException error executing the expression
   */
  default boolean getPartitionsByExpr(String catName, String dbName, String tblName,
      List<Partition> result, GetPartitionsArgs args)
      throws TException {
    return unwrap(TableStore.class).getPartitionsByExpr(new TableName(catName, dbName, tblName), result, args);
  }

  /**
   * Get the number of partitions that match a provided SQL filter.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param filter filter from Hive's SQL where clause
   * @return number of matching partitions.
   * @throws MetaException error accessing the RDBMS or executing the filter
   * @throws NoSuchObjectException no such table
   */
  default int getNumPartitionsByFilter(String catName, String dbName, String tblName, String filter)
    throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).getNumPartitionsByFilter(new TableName(catName, dbName, tblName), filter);
  }

  /**
   * Get the number of partitions that match a given partial specification.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param partVals A partial list of values for partitions in order of the table's partition keys.
   *                  Entries can be empty if you need to specify latter partitions.
   * @return number of matching partitions.
   * @throws MetaException error accessing the RDBMS or working with the specification.
   * @throws NoSuchObjectException no such table.
   */
  default int getNumPartitionsByPs(String catName, String dbName, String tblName, List<String> partVals)
      throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).getNumPartitionsByPs(new TableName(catName, dbName, tblName), partVals);
  }

  /**
   * Get partitions by name.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param partNames list of partition names.  These are names not values, so they will include
   *                  both the key and the value.
   * @return list of matching partitions
   * @throws MetaException error accessing the RDBMS.
   * @throws NoSuchObjectException No such table.
   */
  default List<Partition> getPartitionsByNames(String catName, String dbName, String tblName,
      List<String> partNames) throws MetaException, NoSuchObjectException {
    return getPartitionsByNames(catName, dbName, tblName, new GetPartitionsArgs
        .GetPartitionsArgsBuilder().partNames(partNames).build());
  }

  /**
   * Get partitions by name.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param args additional arguments for getting partitions
   * @return list of matching partitions
   * @throws MetaException error accessing the RDBMS.
   * @throws NoSuchObjectException No such table.
   */
  default List<Partition> getPartitionsByNames(String catName, String dbName, String tblName,
      GetPartitionsArgs args) throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).getPartitionsByNames(new TableName(catName, dbName, tblName), args);
  }

  default Table markPartitionForEvent(String catName, String dbName, String tblName, Map<String,String> partVals, PartitionEventType evtType)
      throws MetaException, UnknownTableException, InvalidPartitionException, UnknownPartitionException {
    return unwrap(TableStore.class).markPartitionForEvent(new TableName(catName, dbName, tblName), partVals, evtType);
  }

  default boolean isPartitionMarkedForEvent(String catName, String dbName, String tblName, Map<String, String> partName, PartitionEventType evtType)
      throws MetaException, UnknownTableException, InvalidPartitionException, UnknownPartitionException {
    return unwrap(TableStore.class).isPartitionMarkedForEvent(new TableName(catName, dbName, tblName), partName, evtType);
  }

 default boolean addRole(String rowName, String ownerName)
      throws InvalidObjectException, MetaException, NoSuchObjectException {
    return unwrap(PrivilegeStore.class).addRole(rowName, ownerName);
  }

  default boolean removeRole(String roleName) throws MetaException, NoSuchObjectException {
    return unwrap(PrivilegeStore.class).removeRole(roleName);
  }

 default boolean grantRole(Role role, String userName, PrincipalType principalType,
      String grantor, PrincipalType grantorType, boolean grantOption)
      throws MetaException, NoSuchObjectException, InvalidObjectException {
    return unwrap(PrivilegeStore.class).grantRole(role, userName, principalType, grantor, grantorType, grantOption);
 }

  default boolean revokeRole(Role role, String userName, PrincipalType principalType,
      boolean grantOption) throws MetaException, NoSuchObjectException {
    return unwrap(PrivilegeStore.class).revokeRole(role, userName, principalType, grantOption);
  }

  default PrincipalPrivilegeSet getUserPrivilegeSet(String userName,
      List<String> groupNames) throws InvalidObjectException, MetaException {
    return unwrap(PrivilegeStore.class).getUserPrivilegeSet(userName, groupNames);
  }

  /**
   * Get privileges for a database for a user.
   * @param catName catalog name
   * @param dbName database name
   * @param userName user name
   * @param groupNames list of groups the user is in
   * @return privileges for that user on indicated database
   * @throws InvalidObjectException no such database
   * @throws MetaException error accessing the RDBMS
   */
  default PrincipalPrivilegeSet getDBPrivilegeSet (String catName, String dbName, String userName,
      List<String> groupNames)  throws InvalidObjectException, MetaException {
    return unwrap(PrivilegeStore.class).getDBPrivilegeSet(catName, dbName, userName, groupNames);
  }

  /**
   * Get privileges for a connector for a user.
   * @param catName catalog name
   * @param connectorName connector name
   * @param userName user name
   * @param groupNames list of groups the user is in
   * @return privileges for that user on indicated connector
   * @throws InvalidObjectException no such database
   * @throws MetaException error accessing the RDBMS
   */
  default PrincipalPrivilegeSet getConnectorPrivilegeSet (String catName, String connectorName, String userName,
      List<String> groupNames)  throws InvalidObjectException, MetaException {
    return unwrap(PrivilegeStore.class).getConnectorPrivilegeSet(catName, connectorName, userName, groupNames);
  }

  /**
   * Get privileges for a table for a user.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param userName user name
   * @param groupNames list of groups the user is in
   * @return privileges for that user on indicated table
   * @throws InvalidObjectException no such table
   * @throws MetaException error accessing the RDBMS
   */
  default PrincipalPrivilegeSet getTablePrivilegeSet (String catName, String dbName, String tableName,
      String userName, List<String> groupNames) throws InvalidObjectException, MetaException {
    return unwrap(PrivilegeStore.class).getTablePrivilegeSet(new TableName(catName, dbName, tableName), userName, groupNames);
  }

  /**
   * Get privileges for a partition for a user.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param partition partition name
   * @param userName user name
   * @param groupNames list of groups the user is in
   * @return privileges for that user on indicated partition
   * @throws InvalidObjectException no such partition
   * @throws MetaException error accessing the RDBMS
   */
 default PrincipalPrivilegeSet getPartitionPrivilegeSet(String catName, String dbName, String tableName,
      String partition, String userName, List<String> groupNames) throws InvalidObjectException, MetaException {
   return unwrap(PrivilegeStore.class).getPartitionPrivilegeSet(new TableName(catName, dbName, tableName), partition, userName, groupNames);
 }

  /**
   * Get privileges for a column in a table or partition for a user.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param partitionName partition name, or null for table level column permissions
   * @param columnName column name
   * @param userName user name
   * @param groupNames list of groups the user is in
   * @return privileges for that user on indicated column in the table or partition
   * @throws InvalidObjectException no such table, partition, or column
   * @throws MetaException error accessing the RDBMS
   */
  default PrincipalPrivilegeSet getColumnPrivilegeSet (String catName, String dbName, String tableName, String partitionName,
      String columnName, String userName, List<String> groupNames) throws InvalidObjectException, MetaException {
    return unwrap(PrivilegeStore.class).getColumnPrivilegeSet(new TableName(catName, dbName, tableName),
        partitionName, columnName, userName, groupNames);
  }

  default List<HiveObjectPrivilege> listPrincipalGlobalGrants(String principalName,
      PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listPrincipalGlobalGrants(principalName, principalType);
  }

  /**
   * For a given principal name and type, list the DB Grants
   * @param principalName principal name
   * @param principalType type
   * @param catName catalog name
   * @param dbName database name
   * @return list of privileges for that principal on the specified database.
   */
  default List<HiveObjectPrivilege> listPrincipalDBGrants(String principalName,
      PrincipalType principalType, String catName, String dbName) {
    return unwrap(PrivilegeStore.class).listPrincipalDBGrants(principalName, principalType, catName, dbName);
  }

  /**
   * For a given principal name and type, list the DC Grants
   * @param principalName principal name
   * @param principalType type
   * @param dcName data connector name
   * @return list of privileges for that principal on the specified data connector.
   */
  default List<HiveObjectPrivilege> listPrincipalDCGrants(String principalName,
                                                  PrincipalType principalType, String dcName) {
    return unwrap(PrivilegeStore.class).listPrincipalDCGrants(principalName, principalType, dcName);
  }

  /**
   * For a given principal name and type, list the Table Grants
   * @param principalName principal name
   * @param principalType type
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @return list of privileges for that principal on the specified database.
   */
 default List<HiveObjectPrivilege> listAllTableGrants(
      String principalName, PrincipalType principalType, String catName, String dbName,
      String tableName) {
   return unwrap(PrivilegeStore.class).listAllTableGrants(principalName, principalType, new TableName(catName, dbName, tableName));
 }

  /**
   * For a given principal name and type, list the Table Grants
   * @param principalName principal name
   * @param principalType type
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param partName partition name (not value)
   * @return list of privileges for that principal on the specified database.
   */
  default List<HiveObjectPrivilege> listPrincipalPartitionGrants(
      String principalName, PrincipalType principalType, String catName, String dbName,
      String tableName, List<String> partValues, String partName) {
    return unwrap(PrivilegeStore.class).listPrincipalPartitionGrants(principalName, principalType,
        new TableName(catName, dbName, tableName), partValues, partName);
  }

  /**
   * For a given principal name and type, list the Table Grants
   * @param principalName principal name
   * @param principalType type
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param columnName column name
   * @return list of privileges for that principal on the specified database.
   */
  default List<HiveObjectPrivilege> listPrincipalTableColumnGrants(
      String principalName, PrincipalType principalType, String catName, String dbName,
      String tableName, String columnName) {
    return unwrap(PrivilegeStore.class).listPrincipalTableColumnGrants(principalName, principalType,
        new TableName(catName, dbName, tableName), columnName);
  }

  /**
   * For a given principal name and type, list the Table Grants
   * @param principalName principal name
   * @param principalType type
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param partName partition name (not value)
   * @param columnName column name
   * @return list of privileges for that principal on the specified database.
   */
  default List<HiveObjectPrivilege> listPrincipalPartitionColumnGrants(
      String principalName, PrincipalType principalType, String catName, String dbName,
      String tableName, List<String> partValues, String partName, String columnName) {
    return unwrap(PrivilegeStore.class).listPrincipalPartitionColumnGrants(principalName, principalType,
        new TableName(catName, dbName, tableName), partValues, partName, columnName);
  }

  default boolean grantPrivileges (PrivilegeBag privileges)
      throws InvalidObjectException, MetaException, NoSuchObjectException {
    return unwrap(PrivilegeStore.class).grantPrivileges(privileges);
  }

  default boolean revokePrivileges(PrivilegeBag privileges, boolean grantOption)
  throws InvalidObjectException, MetaException, NoSuchObjectException {
    return unwrap(PrivilegeStore.class).revokePrivileges(privileges, grantOption);
  }

  default boolean refreshPrivileges(HiveObjectRef objToRefresh, String authorizer, PrivilegeBag grantPrivileges)
  throws InvalidObjectException, MetaException, NoSuchObjectException {
    return unwrap(PrivilegeStore.class).refreshPrivileges(objToRefresh, authorizer, grantPrivileges);
  }

  default org.apache.hadoop.hive.metastore.api.Role getRole(
      String roleName) throws NoSuchObjectException {
    return unwrap(PrivilegeStore.class).getRole(roleName);
  }

  default List<String> listRoleNames() {
    return unwrap(PrivilegeStore.class).listRoleNames();
  }

  default List<Role> listRoles(String principalName,
      PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listRoles(principalName, principalType);
  }

  default List<RolePrincipalGrant> listRolesWithGrants(String principalName,
                                                      PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listRolesWithGrants(principalName, principalType);
  }


  /**
   * Get the role to principal grant mapping for given role
   * @param roleName
   * @return
   */
  default List<RolePrincipalGrant> listRoleMembers(String roleName) {
    return unwrap(PrivilegeStore.class).listRoleMembers(roleName);
  }

  /**
   * Fetch a partition along with privilege information for a particular user.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param partVals partition values
   * @param user_name user to get privilege information for.
   * @param group_names groups to get privilege information for.
   * @return a partition
   * @throws MetaException error accessing the RDBMS.
   * @throws NoSuchObjectException no such partition exists
   * @throws InvalidObjectException error fetching privilege information
   */
  default Partition getPartitionWithAuth(String catName, String dbName, String tblName,
      List<String> partVals, String user_name, List<String> group_names)
      throws MetaException, NoSuchObjectException, InvalidObjectException {
    return unwrap(TableStore.class)
        .getPartitionWithAuth(new TableName(catName, dbName, tblName), partVals, user_name, group_names);
  }

  /**
   * Lists partition names that match a given partial specification
   * @param catName catalog name.
   * @param db_name
   *          The name of the database which has the partitions
   * @param tbl_name
   *          The name of the table which has the partitions
   * @param part_vals
   *          A partial list of values for partitions in order of the table's partition keys.
   *          Entries can be empty if you only want to specify latter partitions.
   * @param max_parts
   *          The maximum number of partitions to return
   * @return A list of partition names that match the partial spec.
   * @throws MetaException error accessing RDBMS
   * @throws NoSuchObjectException No such table exists
   */
  default List<String> listPartitionNamesPs(String catName, String db_name, String tbl_name,
      List<String> part_vals, short max_parts)
      throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).listPartitionNamesPs(new TableName(catName, db_name, tbl_name), part_vals, max_parts);
  }

  /**
   * Lists partitions that match a given partial specification and sets their auth privileges.
   *   If userName and groupNames null, then no auth privileges are set.
   * @param catName catalog name.
   * @param db_name
   *          The name of the database which has the partitions
   * @param tbl_name
   *          The name of the table which has the partitions
   * @param args additional arguments for getting partitions
   * @return A list of partitions that match the partial spec.
   * @throws MetaException error access RDBMS
   * @throws NoSuchObjectException No such table exists
   * @throws InvalidObjectException error access privilege information
   */
  default List<Partition> listPartitionsPsWithAuth(String catName, String db_name, String tbl_name,
      GetPartitionsArgs args) throws MetaException, InvalidObjectException, NoSuchObjectException {
    return unwrap(TableStore.class).listPartitionsPsWithAuth(new TableName(catName, db_name, tbl_name), args);
  }

  /** Persists the given column statistics object to the metastore
   * @param colStats object to persist
   * @return Boolean indicating the outcome of the operation
   * @throws NoSuchObjectException No such table.
   * @throws MetaException error accessing the RDBMS.
   * @throws InvalidObjectException the stats object is invalid
   * @throws InvalidInputException unable to record the stats for the table
   */
  default Map<String, String> updateTableColumnStatistics(ColumnStatistics colStats, String validWriteIds, long writeId)
      throws NoSuchObjectException, MetaException, InvalidObjectException, InvalidInputException {
    return unwrap(ColStatsStore.class).updateTableColumnStatistics(colStats, validWriteIds, writeId);
  }

  /** Persists the given column statistics object to the metastore
   * @deprecated Use {@link #updatePartitionColumnStatistics(Table, MTable, ColumnStatistics, List, String, long)} instead
   * @param statsObj object to persist
   * @param partVals partition values to persist the stats for
   * @return Boolean indicating the outcome of the operation
   * @throws NoSuchObjectException No such table.
   * @throws MetaException error accessing the RDBMS.
   * @throws InvalidObjectException the stats object is invalid
   * @throws InvalidInputException unable to record the stats for the table
   */
  @Deprecated
  default Map<String, String> updatePartitionColumnStatistics(ColumnStatistics statsObj,
      List<String> partVals, String validWriteIds, long writeId)
      throws NoSuchObjectException, MetaException, InvalidObjectException, InvalidInputException {
    ColumnStatisticsDesc statsDesc = statsObj.getStatsDesc();
    String catName = statsDesc.isSetCatName() ? statsDesc.getCatName() : MetaStoreUtils.getDefaultCatalog(getConf());
    Table table = unwrap(TableStore.class)
        .getTable(new TableName(catName, statsDesc.getDbName(), statsDesc.getTableName()), null, -1);
    MTable mTable = ensureGetMTable(statsDesc.getCatName(), statsDesc.getDbName(), statsDesc.getTableName());
    return updatePartitionColumnStatistics(table, mTable, statsObj, partVals, validWriteIds, writeId);
  }

  default Map<String, String> updatePartitionColumnStatistics(Table table, MTable mTable,
      ColumnStatistics statsObj, List<String> partVals,
      String validWriteIds, long writeId)
      throws NoSuchObjectException, MetaException, InvalidObjectException, InvalidInputException {
    return unwrap(ColStatsStore.class).updatePartitionColumnStatistics(table, mTable, statsObj, partVals, validWriteIds, writeId);
  }

  /**
   * Returns the relevant column statistics for a given column in a given table in a given database
   * if such statistics exist.
   * @param catName catalog name.
   * @param dbName name of the database, defaults to current database
   * @param tableName name of the table
   * @param colName names of the columns for which statistics is requested
   * @return Relevant column statistics for the column for the given table
   * @throws NoSuchObjectException No such table
   * @throws MetaException error accessing the RDBMS
   *
   */
  default List<ColumnStatistics> getTableColumnStatistics(String catName, String dbName, String tableName,
    List<String> colName) throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class).getTableColumnStatistics(new TableName(catName, dbName, tableName), colName);
  }

  /**
   * Returns the relevant column statistics for a given column in a given table in a given database
   * if such statistics exist.
   * @param catName catalog name.
   * @param dbName name of the database, defaults to current database
   * @param tableName name of the table
   * @param colName names of the columns for which statistics is requested
   * @param engine engine requesting the statistics
   * @return Relevant column statistics for the column for the given table
   * @throws NoSuchObjectException No such table
   * @throws MetaException error accessing the RDBMS
   *
   */
  default ColumnStatistics getTableColumnStatistics(String catName, String dbName, String tableName,
    List<String> colName, String engine) throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class)
        .getTableColumnStatistics(new TableName(catName, dbName, tableName), colName, engine);
  }

  /**
   * Returns the relevant column statistics for a given column in a given table in a given database
   * if such statistics exist.
   * @param catName catalog name.
   * @param dbName name of the database, defaults to current database
   * @param tableName name of the table
   * @param colName names of the columns for which statistics is requested
   * @param engine engine requesting the statistics
   * @param writeIdList string format of valid writeId transaction list
   * @return Relevant column statistics for the column for the given table
   * @throws NoSuchObjectException No such table
   * @throws MetaException error accessing the RDBMS
   *
   */
  default ColumnStatistics getTableColumnStatistics(
    String catName, String dbName, String tableName,
    List<String> colName, String engine, String writeIdList)
      throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class)
        .getTableColumnStatistics(new TableName(catName, dbName, tableName), colName, engine, writeIdList);
  }

  /**
   * Get statistics for a partition for a set of columns.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param partNames list of partition names.  These are names so must be key1=val1[/key2=val2...]
   * @param colNames list of columns to get stats for
   * @return list of statistics objects
   * @throws MetaException error accessing the RDBMS
   * @throws NoSuchObjectException no such partition.
   */
  default List<List<ColumnStatistics>> getPartitionColumnStatistics(
      String catName, String dbName, String tblName, List<String> partNames, List<String> colNames)
      throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class)
        .getPartitionColumnStatistics(new TableName(catName, dbName, tblName), partNames, colNames);
  }

  /**
   * Get statistics for a partition for a set of columns.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param partNames list of partition names.  These are names so must be key1=val1[/key2=val2...]
   * @param colNames list of columns to get stats for
   * @param engine engine requesting the statistics
   * @return list of statistics objects
   * @throws MetaException error accessing the RDBMS
   * @throws NoSuchObjectException no such partition.
   */
  default List<ColumnStatistics> getPartitionColumnStatistics(
     String catName, String dbName, String tblName, List<String> partNames, List<String> colNames,
     String engine) throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class)
        .getPartitionColumnStatistics(new TableName(catName, dbName, tblName), partNames, colNames, engine);
  }

  /**
   * Get statistics for a partition for a set of columns.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param partNames list of partition names.  These are names so must be key1=val1[/key2=val2...]
   * @param colNames list of columns to get stats for
   * @param engine engine requesting the statistics
   * @param writeIdList string format of valid writeId transaction list
   * @return list of statistics objects
   * @throws MetaException error accessing the RDBMS
   * @throws NoSuchObjectException no such partition.
   */
  default List<ColumnStatistics> getPartitionColumnStatistics(
      String catName, String dbName, String tblName,
      List<String> partNames, List<String> colNames,
      String engine, String writeIdList)
      throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class)
        .getPartitionColumnStatistics(new TableName(catName, dbName, tblName), partNames, colNames, engine, writeIdList);
  }

  /**
   * Deletes column statistics if present associated with a given db, table, partition and a list of cols. If
   * null is passed instead of a colName, stats when present for all columns associated
   * with a given db, table and partition are deleted.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tableName table name.
   * @param partNames partition names.
   * @param colNames a list of column names.
   * @param engine engine for which we want to delete statistics
   * @return Boolean indicating the outcome of the operation
   * @throws NoSuchObjectException no such partition
   * @throws MetaException error access the RDBMS
   * @throws InvalidObjectException error dropping the stats
   * @throws InvalidInputException bad input, such as null table or database name.
   */
  default boolean deletePartitionColumnStatistics(String catName, String dbName, String tableName,
    List<String> partNames, List<String> colNames, String engine)
    throws NoSuchObjectException, MetaException, InvalidObjectException, InvalidInputException {
    return unwrap(ColStatsStore.class)
        .deletePartitionColumnStatistics(new TableName(catName, dbName, tableName), partNames, colNames, engine);
  }

  /**
   * Delete statistics for a single column, a list of columns or all columns in a table.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param colNames a list of column names.  Null to delete stats for all columns in the table.
   * @param engine engine for which we want to delete statistics
   * @return true if the statistics were deleted.
   * @throws NoSuchObjectException no such table or column.
   * @throws MetaException error access the RDBMS.
   * @throws InvalidObjectException error dropping the stats
   * @throws InvalidInputException bad inputs, such as null table name.
   */
  default boolean deleteTableColumnStatistics(String catName, String dbName, String tableName,
    List<String> colNames, String engine)
    throws NoSuchObjectException, MetaException, InvalidObjectException, InvalidInputException {
    return unwrap(ColStatsStore.class).deleteTableColumnStatistics(new TableName(catName, dbName, tableName), colNames, engine);
  }

  long cleanupEvents();

  default boolean addToken(String tokenIdentifier, String delegationToken) {
    return unwrap(TokenStore.class).addToken(tokenIdentifier, delegationToken);
  }

  default boolean removeToken(String tokenIdentifier) {
    return unwrap(TokenStore.class).removeToken(tokenIdentifier);
  }

  default String getToken(String tokenIdentifier) {
    return unwrap(TokenStore.class).getToken(tokenIdentifier);
  }

  default List<String> getAllTokenIdentifiers() {
    return unwrap(TokenStore.class).getAllTokenIdentifiers();
  }

  default int addMasterKey(String key) throws MetaException {
    return unwrap(TokenStore.class).addMasterKey(key);
  }

  default void updateMasterKey(Integer seqNo, String key)
     throws NoSuchObjectException, MetaException {
    unwrap(TokenStore.class).updateMasterKey(seqNo, key);
  }

  default boolean removeMasterKey(Integer keySeq) {
    return unwrap(TokenStore.class).removeMasterKey(keySeq);
  }

  default String[] getMasterKeys() {
    return unwrap(TokenStore.class).getMasterKeys();
  }

  void verifySchema() throws MetaException;

  String getMetaStoreSchemaVersion() throws  MetaException;

  abstract void setMetaStoreSchemaVersion(String version, String comment) throws MetaException;

  /**
   * Drop a list of partitions.
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name
   * @param partNames list of partition names.
   * @throws MetaException error access RDBMS or storage.
   * @throws NoSuchObjectException One or more of the partitions does not exist.
   */
  default void dropPartitions(String catName, String dbName, String tblName, List<String> partNames)
      throws MetaException, NoSuchObjectException {
    unwrap(TableStore.class).dropPartitions(new TableName(catName, dbName, tblName), partNames);
  }

  /**
   * List all DB grants for a given principal.
   * @param principalName principal name
   * @param principalType type
   * @return all DB grants for this principal
   */
  default List<HiveObjectPrivilege> listPrincipalDBGrantsAll(
      String principalName, PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listPrincipalDBGrantsAll(principalName, principalType);
  }

  /**
   * List all DC grants for a given principal.
   * @param principalName principal name
   * @param principalType type
   * @return all DC grants for this principal
   */
  default List<HiveObjectPrivilege> listPrincipalDCGrantsAll(
          String principalName, PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listPrincipalDCGrantsAll(principalName, principalType);
  }

  /**
   * List all Table grants for a given principal
   * @param principalName principal name
   * @param principalType type
   * @return all Table grants for this principal
   */
  default List<HiveObjectPrivilege> listPrincipalTableGrantsAll(
      String principalName, PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listPrincipalTableGrantsAll(principalName, principalType);
  }

  /**
   * List all Partition grants for a given principal
   * @param principalName principal name
   * @param principalType type
   * @return all Partition grants for this principal
   */
  default List<HiveObjectPrivilege> listPrincipalPartitionGrantsAll(
      String principalName, PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listPrincipalPartitionGrantsAll(principalName, principalType);
  }

  /**
   * List all Table column grants for a given principal
   * @param principalName principal name
   * @param principalType type
   * @return all Table column grants for this principal
   */
  default List<HiveObjectPrivilege> listPrincipalTableColumnGrantsAll(
      String principalName, PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listPrincipalTableColumnGrantsAll(principalName, principalType);
  }

  /**
   * List all Partition column grants for a given principal
   * @param principalName principal name
   * @param principalType type
   * @return all Partition column grants for this principal
   */
  default List<HiveObjectPrivilege> listPrincipalPartitionColumnGrantsAll(
      String principalName, PrincipalType principalType) {
    return unwrap(PrivilegeStore.class).listPrincipalPartitionColumnGrantsAll(principalName, principalType);
  }

  default List<HiveObjectPrivilege> listGlobalGrantsAll() {
    return unwrap(PrivilegeStore.class).listGlobalGrantsAll();
  }

  /**
   * Find all the privileges for a given database.
   * @param catName catalog name
   * @param dbName database name
   * @return list of all privileges.
   */
  default List<HiveObjectPrivilege> listDBGrantsAll(String catName, String dbName) {
    return unwrap(PrivilegeStore.class).listDBGrantsAll(catName, dbName);
  }

  /**
   * Find all the privileges for a given data connector.
   * @param dcName data connector name
   * @return list of all privileges.
   */
  default List<HiveObjectPrivilege> listDCGrantsAll(String dcName) {
    return unwrap(PrivilegeStore.class).listDCGrantsAll(dcName);
  }

  /**
   * Find all of the privileges for a given column in a given partition.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param partitionName partition name (not value)
   * @param columnName column name
   * @return all privileges on this column in this partition
   */
  default List<HiveObjectPrivilege> listPartitionColumnGrantsAll(
      String catName, String dbName, String tableName, String partitionName, String columnName) {
    return unwrap(PrivilegeStore.class).listPartitionColumnGrantsAll(new TableName(catName, dbName, tableName),
        partitionName, columnName);
  }

  /**
   * Find all of the privileges for a given table
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @return all privileges on this table
   */
  default List<HiveObjectPrivilege> listTableGrantsAll(String catName, String dbName, String tableName) {
    return unwrap(PrivilegeStore.class).listTableGrantsAll(new TableName(catName, dbName, tableName));
  }

  /**
   * Find all of the privileges for a given partition.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param partitionName partition name (not value)
   * @return all privileges on this partition
   */
  default List<HiveObjectPrivilege> listPartitionGrantsAll(
      String catName, String dbName, String tableName, String partitionName) {
    return unwrap(PrivilegeStore.class).listPartitionGrantsAll(new TableName(catName, dbName, tableName), partitionName);
  }

  /**
   * Find all of the privileges for a given column in a given table.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param columnName column name
   * @return all privileges on this column in this table
   */
  default List<HiveObjectPrivilege> listTableColumnGrantsAll(
      String catName, String dbName, String tableName, String columnName) {
    return unwrap(PrivilegeStore.class).listTableColumnGrantsAll(new TableName(catName, dbName, tableName), columnName);
  }

  /**
   * Register a user-defined function based on the function specification passed in.
   * @param func function to create
   * @throws InvalidObjectException incorrectly specified function
   * @throws MetaException error accessing the RDBMS
   */
  void createFunction(Function func)
      throws InvalidObjectException, MetaException;

  /**
   * Alter function based on new function specs.
   * @param dbName database name
   * @param funcName function name
   * @param newFunction new function specification
   * @throws InvalidObjectException no such function, or incorrectly specified new function
   * @throws MetaException incorrectly specified function
   */
  void alterFunction(String catName, String dbName, String funcName, Function newFunction)
      throws InvalidObjectException, MetaException;

  /**
   * Drop a function definition.
   * @param dbName database name
   * @param funcName function name
   * @throws MetaException incorrectly specified function
   * @throws NoSuchObjectException no such function
   * @throws InvalidObjectException not sure when this is thrown
   * @throws InvalidInputException not sure when this is thrown
   */
  void dropFunction(String catName, String dbName, String funcName)
      throws MetaException, NoSuchObjectException, InvalidObjectException, InvalidInputException;

  /**
   * Retrieve function by name.
   * @param dbName database name
   * @param funcName function name
   * @return the function
   * @throws MetaException incorrectly specified function
   */
  Function getFunction(String catName, String dbName, String funcName) throws MetaException;

  /**
   * Retrieve all functions.
   * @return all functions in a catalog
   * @throws MetaException incorrectly specified function
   */
  List<Function> getAllFunctions(String catName) throws MetaException;

  /**
   * Retrieve list of function names based on name pattern.
   * @param dbName database name
   * @param pattern pattern to match
   * @return functions that match the pattern
   * @throws MetaException incorrectly specified function
   */
  <T> List<T> getFunctionsRequest(String catName, String dbName, String pattern,
      boolean isReturnNames) throws MetaException;

  /**
   * Get aggregated stats for a table or partition(s).
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param partNames list of partition names.  These are the names of the partitions, not
   *                  values.
   * @param colNames list of column names
   * @param engine engine requesting the statistics
   * @return aggregated stats
   * @throws MetaException error accessing RDBMS
   * @throws NoSuchObjectException no such table or partition
   */
  default AggrStats get_aggr_stats_for(String catName, String dbName, String tblName,
    List<String> partNames, List<String> colNames, String engine) throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class)
        .get_aggr_stats_for(new TableName(catName, dbName, tblName), partNames, colNames, engine);
  }

  /**
   * Get aggregated stats for a table or partition(s).
   * @param catName catalog name.
   * @param dbName database name.
   * @param tblName table name.
   * @param partNames list of partition names.  These are the names of the partitions, not
   *                  values.
   * @param colNames list of column names
   * @param engine engine requesting the statistics
   * @param writeIdList string format of valid writeId transaction list
   * @return aggregated stats
   * @throws MetaException error accessing RDBMS
   * @throws NoSuchObjectException no such table or partition
   */
  default AggrStats get_aggr_stats_for(String catName, String dbName, String tblName,
    List<String> partNames, List<String> colNames,
    String engine, String writeIdList)
      throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class)
        .get_aggr_stats_for(new TableName(catName, dbName, tblName), partNames, colNames, engine, writeIdList);
  }

  /**
   * Get column stats for all partitions of all tables in the database
   * @param catName catalog name
   * @param dbName database name
   * @return List of column stats objects for all partitions of all tables in the database
   * @throws MetaException error accessing RDBMS
   * @throws NoSuchObjectException no such database
   */
  default List<ColStatsObjWithSourceInfo> getPartitionColStatsForDatabase(String catName, String dbName)
      throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class).getPartitionColStatsForDatabase(catName, dbName);
  }

    /**
   * Get the next notification event.
   * @param rqst Request containing information on the last processed notification.
   * @return list of notifications, sorted by eventId
   */
  default NotificationEventResponse getNextNotification(NotificationEventRequest rqst) {
    return unwrap(NotificationStore.class).getNextNotification(rqst);
  }

  /**
   * Add a notification entry.  This should only be called from inside the metastore
   * @param event the notification to add
   * @throws MetaException error accessing RDBMS
   */
  default void addNotificationEvent(NotificationEvent event) throws MetaException {
    unwrap(NotificationStore.class).addNotificationEvent(event);
  }

  /**
   * Remove older notification events.
   *
   * @param olderThan Remove any events older or equal to a given number of seconds
   */
  default void cleanNotificationEvents(int olderThan) {
    unwrap(NotificationStore.class).cleanNotificationEvents(olderThan);
  }

  /**
   * Get the last issued notification event id.  This is intended for use by the export command
   * so that users can determine the state of the system at the point of the export,
   * and determine which notification events happened before or after the export.
   * @return
   */
  default CurrentNotificationEventId getCurrentNotificationEventId() {
    return unwrap(NotificationStore.class).getCurrentNotificationEventId();
  }

  /**
   * Get the number of events corresponding to given database with fromEventId.
   * This is intended for use by the repl commands to track the progress of incremental dump.
   * @return
   */
  default NotificationEventsCountResponse getNotificationEventsCount(NotificationEventsCountRequest rqst) {
    return unwrap(NotificationStore.class).getNotificationEventsCount(rqst);
  }

  /*
   * Flush any catalog objects held by the metastore implementation.  Note that this does not
   * flush statistics objects.  This should be called at the beginning of each query.
   */
  default void flushCache() {
    // NOP as there's no caching
  }

  /**
   * @param fileIds List of file IDs from the filesystem.
   * @return File metadata buffers from file metadata cache. The array is fileIds-sized, and
   *         the entries (or nulls, if metadata is not in cache) correspond to fileIds in the list
   */
  default ByteBuffer[] getFileMetadata(List<Long> fileIds) throws MetaException {
    throw new UnsupportedOperationException();
  }

  /**
   * @param fileIds List of file IDs from the filesystem.
   * @param metadata Metadata buffers corresponding to fileIds in the list.
   * @param type The type; determines the class that can do additional processing for metadata.
   */
  default void putFileMetadata(List<Long> fileIds, List<ByteBuffer> metadata,
      FileMetadataExprType type) throws MetaException {
    throw new UnsupportedOperationException();
  }

  /**
   * @return Whether file metadata cache is supported by this implementation.
   */
  default boolean isFileMetadataSupported() {
    return false;
  }

  /**
   * Gets file metadata from cache after applying a format-specific expression that can
   * produce additional information based on file metadata and also filter the file list.
   * @param fileIds List of file IDs from the filesystem.
   * @param expr Format-specific serialized expression applicable to the files' metadatas.
   * @param type Expression type; used to determine the class that handles the metadata.
   * @param metadatas Output parameter; fileIds-sized array to receive the metadatas
   *                  for corresponding files, if any.
   * @param exprResults Output parameter; fileIds-sized array to receive the format-specific
   *                    expression results for the corresponding files.
   * @param eliminated Output parameter; fileIds-sized array to receive the indication of whether
   *                   the corresponding files are entirely eliminated by the expression.
   */
  default void getFileMetadataByExpr(List<Long> fileIds, FileMetadataExprType type, byte[] expr,
      ByteBuffer[] metadatas, ByteBuffer[] exprResults, boolean[] eliminated)
          throws MetaException {
    throw new UnsupportedOperationException();
  }

  /** Gets file metadata handler for the corresponding type. */
  default FileMetadataHandler getFileMetadataHandler(FileMetadataExprType type) {
    throw new UnsupportedOperationException();
  }

  /**
   * Gets total number of tables.
   */
  @InterfaceStability.Evolving
  default int getTableCount() throws MetaException {
    return unwrap(TableStore.class).getObjectCount("tableName", MTable.class.getName());
  }

  /**
   * Gets total number of partitions.
   */
  @InterfaceStability.Evolving
  default int getPartitionCount() throws MetaException {
    return unwrap(TableStore.class).getObjectCount("partitionName", MPartition.class.getName());
  }

  /**
   * Gets total number of databases.
   */
  @InterfaceStability.Evolving
  default int getDatabaseCount() throws MetaException {
    return unwrap(TableStore.class).getObjectCount("name", MDatabase.class.getName());
  }

  /**
   * SQLPrimaryKey represents a single primary key column.
   * Since a table can have one or more primary keys ( in case of composite primary key ),
   * this method returns List&lt;SQLPrimaryKey&gt;
   * @param request primary key request
   * @return list of primary key columns or an empty list if the table does not have a primary key
   * @throws MetaException error accessing the RDBMS
   */
  default List<SQLPrimaryKey> getPrimaryKeys(PrimaryKeysRequest request)
      throws MetaException {
    return unwrap(ConstraintStore.class).getPrimaryKeys(request);
  }

  /**
   * SQLForeignKey represents a single foreign key column.
   * Since a table can have one or more foreign keys ( in case of composite foreign key ),
   * this method returns List&lt;SQLForeignKey&gt;
   * @param request ForeignKeysRequest object
   * @return List of all matching foreign key columns.  Note that if more than one foreign key
   * matches the arguments the results here will be all mixed together into a single list.
   * @throws MetaException error access the RDBMS.
   */
  default List<SQLForeignKey> getForeignKeys(ForeignKeysRequest request)
      throws MetaException {
    return unwrap(ConstraintStore.class).getForeignKeys(request);
  }

  /**
   * SQLUniqueConstraint represents a single unique constraint column.
   * Since a table can have one or more unique constraint ( in case of composite unique constraint ),
   * this method returns List&lt;SQLUniqueConstraint&gt;
   * @param request UniqueConstraintsRequest object.
   * @return list of unique constraints
   * @throws MetaException error access the RDBMS.
   */
  default List<SQLUniqueConstraint> getUniqueConstraints(UniqueConstraintsRequest request) throws MetaException {
    return unwrap(ConstraintStore.class).getUniqueConstraints(request);
  }

  /**
   * SQLNotNullConstraint represents a single not null constraint column.
   * Since a table can have one or more not null constraint ( in case of composite not null constraint ),
   * this method returns List&lt;SQLNotNullConstraint&gt;
   * @param request NotNullConstraintsRequest object.
   * @return list of not null constraints
   * @throws MetaException error accessing the RDBMS.
   */
  default List<SQLNotNullConstraint> getNotNullConstraints(NotNullConstraintsRequest request) throws MetaException {
    return unwrap(ConstraintStore.class).getNotNullConstraints(request);
  }

  /**
   * SQLDefaultConstraint represents a single default constraint column.
   * Since a table can have one or more default constraint ( in case of composite default constraint ),
   * this method returns List&lt;SQLDefaultConstraint&gt;
   * @param request DefaultConstraintsRequest object.
   * @return list of default values defined on the table.
   * @throws MetaException error accessing the RDBMS
   */
  default List<SQLDefaultConstraint> getDefaultConstraints(DefaultConstraintsRequest request) throws MetaException {
    return unwrap(ConstraintStore.class).getDefaultConstraints(request);
  }

  /**
   * SQLCheckConstraint represents a single check constraint column.
   * Since a table can have one or more check constraint ( in case of composite check constraint ),
   * this method returns List&lt;SQLCheckConstraint&gt;
   * @param request CheckConstraintsRequest object.
   * @return ccheck constraints for this table
   * @throws MetaException error accessing the RDBMS
   */
  default List<SQLCheckConstraint> getCheckConstraints(CheckConstraintsRequest request) throws MetaException {
    return unwrap(ConstraintStore.class).getCheckConstraints(request);
  }

  /**
   * Get table constraints
   * @param request AllTableConstraintsRequest object
   * @return all constraints for this table
   * @throws MetaException
   * @throws NoSuchObjectException
   */
  default SQLAllTableConstraints getAllTableConstraints(AllTableConstraintsRequest request)
      throws MetaException, NoSuchObjectException {
    return unwrap(ConstraintStore.class).getAllTableConstraints(request);
  }

  /**
   * Create a table with constraints
   * @param tbl table definition
   * @param constraints wrapper of all table constraints
   * @return list of constraint names
   * @throws InvalidObjectException one of the provided objects is malformed.
   * @throws MetaException error accessing the RDBMS
   */
  default SQLAllTableConstraints createTableWithConstraints(Table tbl, SQLAllTableConstraints constraints)
      throws InvalidObjectException, MetaException {
    return unwrap(ConstraintStore.class).createTableWithConstraints(tbl, constraints);
  }

  /**
   * Drop a constraint, any constraint.  I have no idea why add and get each have separate
   * methods for each constraint type but drop has only one.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param constraintName name of the constraint
   * @throws NoSuchObjectException no constraint of this name exists
   */
  default void dropConstraint(String catName, String dbName, String tableName,
                              String constraintName) throws NoSuchObjectException {
    dropConstraint(catName, dbName, tableName, constraintName, false);
  }

  /**
   * Drop a constraint, any constraint.  I have no idea why add and get each have separate
   * methods for each constraint type but drop has only one.
   * @param catName catalog name
   * @param dbName database name
   * @param tableName table name
   * @param constraintName name of the constraint
   * @param missingOk if true, it is not an error if there is no constraint of this name.  If
   *                  false and there is no constraint of this name an exception will be thrown.
   * @throws NoSuchObjectException no constraint of this name exists and missingOk = false
   */
  default void dropConstraint(String catName, String dbName, String tableName, String constraintName,
                      boolean missingOk) throws NoSuchObjectException {
    unwrap(ConstraintStore.class).dropConstraint(new TableName(catName, dbName, tableName), constraintName, missingOk);
  }

  /**
   * Add a primary key to a table.
   * @param pks Columns in the primary key.
   * @return the name of the constraint, as a list of strings.
   * @throws InvalidObjectException The SQLPrimaryKeys list is malformed
   * @throws MetaException error accessing the RDMBS
   */
  default List<SQLPrimaryKey> addPrimaryKeys(List<SQLPrimaryKey> pks) throws InvalidObjectException, MetaException {
    return unwrap(ConstraintStore.class).addPrimaryKeys(pks);
  }

  /**
   * Add a foreign key to a table.
   * @param fks foreign key specification
   * @return foreign key name.
   * @throws InvalidObjectException the specification is malformed.
   * @throws MetaException error accessing the RDBMS.
   */
  default List<SQLForeignKey> addForeignKeys(List<SQLForeignKey> fks) throws InvalidObjectException, MetaException {
    return unwrap(ConstraintStore.class).addForeignKeys(fks);
  }

  /**
   * Add unique constraints to a table.
   * @param uks unique constraints specification
   * @return unique constraint names.
   * @throws InvalidObjectException the specification is malformed.
   * @throws MetaException error accessing the RDBMS.
   */
  default List<SQLUniqueConstraint> addUniqueConstraints(List<SQLUniqueConstraint> uks) throws InvalidObjectException, MetaException {
    return unwrap(ConstraintStore.class).addUniqueConstraints(uks);
  }

  /**
   * Add not null constraints to a table.
   * @param nns not null constraint specifications
   * @return constraint names.
   * @throws InvalidObjectException the specification is malformed.
   * @throws MetaException error accessing the RDBMS.
   */
  default List<SQLNotNullConstraint> addNotNullConstraints(List<SQLNotNullConstraint> nns)
      throws InvalidObjectException, MetaException {
    return unwrap(ConstraintStore.class).addNotNullConstraints(nns);
  }

  /**
   * Add default values to a table definition.
   * @param dv list of default values
   * @return constraint names
   * @throws InvalidObjectException the specification is malformed.
   * @throws MetaException error accessing the RDBMS.
   */
  default List<SQLDefaultConstraint> addDefaultConstraints(List<SQLDefaultConstraint> dv)
      throws InvalidObjectException, MetaException {
    return unwrap(ConstraintStore.class).addDefaultConstraints(dv);
  }

  /**
   * Add check constraints to a table.
   * @param cc check constraints to add
   * @return list of constraint names
   * @throws InvalidObjectException the specification is malformed
   * @throws MetaException error accessing the RDBMS
   */
  default List<SQLCheckConstraint> addCheckConstraints(List<SQLCheckConstraint> cc)
      throws InvalidObjectException, MetaException {
    return unwrap(ConstraintStore.class).addCheckConstraints(cc);
  }

  /**
   * Gets the unique id of the backing datastore for the metadata.
   * @return
   * @throws MetaException
   */
  String getMetastoreDbUuid() throws MetaException;

  default void createResourcePlan(WMResourcePlan resourcePlan, String copyFrom, int defaultPoolSize)
      throws AlreadyExistsException, MetaException, InvalidObjectException, NoSuchObjectException {
    unwrap(WMStore.class).createResourcePlan(resourcePlan, copyFrom, defaultPoolSize);
  }

  default WMFullResourcePlan getResourcePlan(String name, String string) throws NoSuchObjectException, MetaException {
    return unwrap(WMStore.class).getResourcePlan(name, string);
  }

  default List<WMResourcePlan> getAllResourcePlans(String string) throws MetaException {
    return unwrap(WMStore.class).getAllResourcePlans(string);
  }

  default WMFullResourcePlan alterResourcePlan(String name, String ns, WMNullableResourcePlan resourcePlan,
      boolean canActivateDisabled, boolean canDeactivate, boolean isReplace)
      throws AlreadyExistsException, NoSuchObjectException, InvalidOperationException,
          MetaException {
    return unwrap(WMStore.class).alterResourcePlan(name, ns, resourcePlan, canActivateDisabled, canDeactivate, isReplace);
  }

  default WMFullResourcePlan getActiveResourcePlan(String ns) throws MetaException {
    return unwrap(WMStore.class).getActiveResourcePlan(ns);
  }

  default WMValidateResourcePlanResponse validateResourcePlan(String name, String ns)
      throws NoSuchObjectException, InvalidObjectException, MetaException {
    return unwrap(WMStore.class).validateResourcePlan(name, ns);
  }

  default void dropResourcePlan(String name, String ns) throws NoSuchObjectException, MetaException {
    unwrap(WMStore.class).dropResourcePlan(name, ns);
  }

  default void createWMTrigger(WMTrigger trigger)
      throws AlreadyExistsException, NoSuchObjectException, InvalidOperationException,
          MetaException {
    unwrap(WMStore.class).createWMTrigger(trigger);
  }

  default void alterWMTrigger(WMTrigger trigger)
      throws NoSuchObjectException, InvalidOperationException, MetaException {
    unwrap(WMStore.class).alterWMTrigger(trigger);
  }

  default void dropWMTrigger(String resourcePlanName, String triggerName, String ns)
      throws NoSuchObjectException, InvalidOperationException, MetaException {
    unwrap(WMStore.class).dropWMTrigger(resourcePlanName, triggerName, ns);
  }

  default List<WMTrigger> getTriggersForResourcePlan(String resourcePlanName, String ns)
      throws NoSuchObjectException, MetaException {
    return unwrap(WMStore.class).getTriggersForResourcePlan(resourcePlanName, ns);
  }

  default void createPool(WMPool pool) throws AlreadyExistsException, NoSuchObjectException,
      InvalidOperationException, MetaException {
    unwrap(WMStore.class).createPool(pool);
  }

  default void alterPool(WMNullablePool pool, String poolPath) throws AlreadyExistsException,
      NoSuchObjectException, InvalidOperationException, MetaException {
    unwrap(WMStore.class).alterPool(pool, poolPath);
  }

  default void dropWMPool(String resourcePlanName, String poolPath, String ns)
      throws NoSuchObjectException, InvalidOperationException, MetaException {
    unwrap(WMStore.class).dropWMPool(resourcePlanName, poolPath, ns);
  }

  default void createOrUpdateWMMapping(WMMapping mapping, boolean update)
      throws AlreadyExistsException, NoSuchObjectException, InvalidOperationException,
          MetaException {
    unwrap(WMStore.class).createOrUpdateWMMapping(mapping, update);
  }

  default void dropWMMapping(WMMapping mapping)
      throws NoSuchObjectException, InvalidOperationException, MetaException {
    unwrap(WMStore.class).dropWMMapping(mapping);
  }

  default void createWMTriggerToPoolMapping(String resourcePlanName, String triggerName, String poolPath, String ns)
      throws AlreadyExistsException, NoSuchObjectException, InvalidOperationException,
          MetaException {
    unwrap(WMStore.class).createWMTriggerToPoolMapping(resourcePlanName, triggerName, poolPath, ns);
  }

  default void dropWMTriggerToPoolMapping(String resourcePlanName, String triggerName, String poolPath, String ns)
      throws NoSuchObjectException, InvalidOperationException, MetaException {
    unwrap(WMStore.class).dropWMTriggerToPoolMapping(resourcePlanName, triggerName, poolPath, ns);
  }

  /**
   * Create a new ISchema.
   * @param schema schema to create
   * @throws AlreadyExistsException there's already a schema with this name
   * @throws MetaException general database exception
   */
  void createISchema(ISchema schema) throws AlreadyExistsException, MetaException,
      NoSuchObjectException;

  /**
   * Alter an existing ISchema.  This assumes the caller has already checked that such a schema.
   * exists.
   * @param schemaName name of the schema
   * @param newSchema new schema object
   * @throws NoSuchObjectException no function with this name exists
   * @throws MetaException general database exception
   */
  void alterISchema(ISchemaName schemaName, ISchema newSchema) throws NoSuchObjectException, MetaException;

  /**
   * Get an ISchema by name.
   * @param schemaName schema descriptor
   * @return ISchema
   * @throws MetaException general database exception
   */
  ISchema getISchema(ISchemaName schemaName) throws MetaException;

  /**
   * Drop an ISchema.
   * This does not check whether there are valid versions of the schema in
   * existence, it assumes the caller has already done that.
   * @param schemaName schema descriptor
   * @throws NoSuchObjectException no schema of this name exists
   * @throws MetaException general database exception
   */
  void dropISchema(ISchemaName schemaName) throws NoSuchObjectException, MetaException;

  /**
   * Create a new version of an existing schema.
   * @param schemaVersion version number
   * @throws AlreadyExistsException a version of the schema with the same version number already
   * exists.
   * @throws InvalidObjectException the passed in SchemaVersion object has problems.
   * @throws NoSuchObjectException no schema with the passed in name exists.
   * @throws MetaException general database exception
   */
  void addSchemaVersion(SchemaVersion schemaVersion)
      throws AlreadyExistsException, InvalidObjectException, NoSuchObjectException, MetaException;

  /**
   * Alter a schema version.
   * Note that the Thrift interface only supports changing the serde
   * mapping and states.  This method does not guarantee it will check anymore than that.  This
   * method does not understand the state transitions and just assumes that the new state it is
   * passed is reasonable.
   * @param version version descriptor for the schema
   * @param newVersion altered SchemaVersion
   * @throws NoSuchObjectException no such version of the named schema exists
   * @throws MetaException general database exception
   */
  void alterSchemaVersion(SchemaVersionDescriptor version, SchemaVersion newVersion)
      throws NoSuchObjectException, MetaException;

  /**
   * Get a specific schema version.
   * @param version version descriptor for the schema
   * @return the SchemaVersion
   * @throws MetaException general database exception
   */
  SchemaVersion getSchemaVersion(SchemaVersionDescriptor version) throws MetaException;

  /**
   * Get the latest version of a schema.
   * @param schemaName name of the schema
   * @return latest version of the schema
   * @throws MetaException general database exception
   */
  SchemaVersion getLatestSchemaVersion(ISchemaName schemaName) throws MetaException;

  /**
   * Get all of the versions of a schema.
   * @param schemaName name of the schema
   * @return all versions of the schema
   * @throws MetaException general database exception
   */
  List<SchemaVersion> getAllSchemaVersion(ISchemaName schemaName) throws MetaException;

  /**
   * Find all SchemaVersion objects that match a query.
   * The query will select all SchemaVersions
   * that are equal to all of the non-null passed in arguments.  That is, if arguments
   * colName='name', colNamespace=null, type='string' are passed in, then all schemas that have
   * a column with colName 'name' and type 'string' will be returned.
   * @param colName column name.  Null is ok, which will cause this field to not be used in the
   *                query.
   * @param colNamespace column namespace.   Null is ok, which will cause this field to not be
   *                     used in the query.
   * @param type column type.   Null is ok, which will cause this field to not be used in the
   *             query.
   * @return List of all SchemaVersions that match.  Note that there is no expectation that these
   * SchemaVersions derive from the same ISchema.  The list will be empty if there are no
   * matching SchemaVersions.
   * @throws MetaException general database exception
   */
  List<SchemaVersion> getSchemaVersionsByColumns(String colName, String colNamespace, String type)
      throws MetaException;

  /**
   * Drop a version of the schema.
   * @param version version descriptor for the schema
   * @throws NoSuchObjectException no such version of the named schema exists
   * @throws MetaException general database exception
   */
  void dropSchemaVersion(SchemaVersionDescriptor version) throws NoSuchObjectException, MetaException;

  /**
   * Get serde information.
   * @param serDeName name of the SerDe
   * @return the SerDe, or null if there is no such serde
   * @throws NoSuchObjectException no serde with this name exists
   * @throws MetaException general database exception
   */
  SerDeInfo getSerDeInfo(String serDeName) throws NoSuchObjectException, MetaException;

  /**
   * Add a serde.
   * @param serde serde to add
   * @throws AlreadyExistsException a serde of this name already exists
   * @throws MetaException general database exception
   */
  void addSerde(SerDeInfo serde) throws AlreadyExistsException, MetaException;

  /** Adds a RuntimeStat for persistence. */
  default void addRuntimeStat(RuntimeStat stat) throws MetaException {
    unwrap(WMStore.class).addRuntimeStat(stat);
  }

  /** Reads runtime statistic entries. */
  default List<RuntimeStat> getRuntimeStats(int maxEntries, int maxCreateTime) throws MetaException {
    return unwrap(WMStore.class).getRuntimeStats(maxEntries, maxCreateTime);
  }

  /** Removes outdated statistics. */
  default int deleteRuntimeStats(int maxRetainSecs) throws MetaException {
    return unwrap(WMStore.class).deleteRuntimeStats(maxRetainSecs);
  }

  default List<TableName> getTableNamesWithStats() throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class).getTableNamesWithStats();
  }

  default List<TableName> getAllTableNamesForStats() throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class).getAllTableNamesForStats();
  }

  default Map<String, List<String>> getPartitionColsWithStats(String catName, String dbName,
      String tableName) throws MetaException, NoSuchObjectException {
    return unwrap(ColStatsStore.class).getPartitionColsWithStats(new TableName(catName, dbName, tableName));
  }

  /**
   * Remove older notification events.
   * @param olderThan Remove any events older or equal to a given number of seconds
   */
  default void cleanWriteNotificationEvents(int olderThan) {
    unwrap(NotificationStore.class).cleanWriteNotificationEvents(olderThan);
  }

  /**
   * Get all write events for a specific transaction .
   * @param txnId get all the events done by this transaction
   * @param dbName the name of db for which dump is being taken
   * @param tableName the name of the table for which the dump is being taken
   */
  default List<WriteEventInfo> getAllWriteEventInfo(long txnId, String dbName, String tableName) throws MetaException {
    return unwrap(NotificationStore.class).getAllWriteEventInfo(txnId, dbName, tableName);
  }

  /**
   * Checking if table is part of a materialized view.
   * @param catName catalog the table is in
   * @param dbName database the table is in
   * @param tblName table name
   * @return list of materialized views that uses the table
   */
  default List<String> isPartOfMaterializedView(String catName, String dbName, String tblName) {
    return unwrap(TableStore.class).isPartOfMaterializedView(new TableName(catName, dbName, tblName));
  }

  /**
   * Returns details about a scheduled query by name.
   *
   * @throws NoSuchObjectException if an object by the given name dosen't exists.
   */
  ScheduledQuery getScheduledQuery(ScheduledQueryKey scheduleKey) throws MetaException, NoSuchObjectException;

  /**
   * Carries out maintenance of scheduled queries (insert/update/drop).
   */
  void scheduledQueryMaintenance(ScheduledQueryMaintenanceRequest request)
      throws MetaException, NoSuchObjectException, AlreadyExistsException, InvalidInputException;

  /**
   * Checks whenever a query is available for execution.
   *
   * @return optionally a scheduled query to be processed.
   */
  ScheduledQueryPollResponse scheduledQueryPoll(ScheduledQueryPollRequest request) throws MetaException;

  /**
   * Registers the progress a scheduled query being executed.
   */
  void scheduledQueryProgress(ScheduledQueryProgressInfo info)
      throws MetaException, NoSuchObjectException, InvalidOperationException;

  /**
   * Add the replication metrics and progress info.
   * @param replicationMetricList
   */
  void addReplicationMetrics(ReplicationMetricList replicationMetricList);

  /**
   * Gets the replication metrics and progress info.
   * @param replicationMetricsRequest
   */
  ReplicationMetricList getReplicationMetrics(GetReplicationMetricsRequest replicationMetricsRequest);

  default Map<String, Map<String, String>> updatePartitionColumnStatisticsInBatch(
          Map<String, ColumnStatistics> partColStatsMap,
          Table tbl, List<TransactionalMetaStoreEventListener> listeners,
          String validWriteIds, long writeId)
          throws NoSuchObjectException, MetaException, InvalidObjectException, InvalidInputException {
    return unwrap(ColStatsStore.class).updatePartitionColumnStatisticsInBatch(partColStatsMap, tbl, listeners, validWriteIds, writeId);
  }

  int deleteReplicationMetrics(int maxRetainSecs);

  int deleteScheduledExecutions(int maxRetainSecs);

  int markScheduledExecutionsTimedOut(int timeoutSecs) throws InvalidOperationException, MetaException;

  default void deleteAllPartitionColumnStatistics(TableName tn, String writeIdList)
      throws MetaException, NoSuchObjectException {
    unwrap(ColStatsStore.class).deleteAllPartitionColumnStatistics(tn, writeIdList);
  }

  void createOrUpdateStoredProcedure(StoredProcedure proc) throws NoSuchObjectException, MetaException;

  StoredProcedure getStoredProcedure(String catName, String db, String name) throws MetaException;

  void dropStoredProcedure(String catName, String dbName, String funcName) throws MetaException;

  List<String> getAllStoredProcedures(ListStoredProcedureRequest request);

  void addPackage(AddPackageRequest request) throws MetaException, NoSuchObjectException;
  Package findPackage(GetPackageRequest request);
  List<String> listPackages(ListPackageRequest request);
  void dropPackage(DropPackageRequest request);
  default MTable ensureGetMTable(String catName, String dbName, String tblName) throws NoSuchObjectException {
    return unwrap(TableStore.class).ensureGetMTable(new TableName(catName, dbName, tblName));
  }

  MDatabase ensureGetMDatabase(String catName, String dbName) throws NoSuchObjectException;

  /** Persistent Property Management. */
  default PropertyStore getPropertyStore() {
    return null;
  }

  /**
   * Updates a given table parameter with expected value.
   *
   * @return the number of rows updated
   */
  default long updateParameterWithExpectedValue(Table table, String key, String expectedValue, String newValue)
      throws MetaException, NoSuchObjectException {
    return unwrap(TableStore.class).updateParameterWithExpectedValue(table, key, expectedValue, newValue);
  }

  /**
   * Returns an object that implements the given interface to allow the operation
   * on the specific metadata.
   *
   * @param iface A Class defining an interface that the result must implement
   * @return an object that implements the interface
   * @throws RuntimeException If the context cannot be unwrapped to the provided class
   */
  <T> T unwrap(Class<T> iface);

}
