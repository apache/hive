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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.annotation.MetastoreUnitTest;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesRequest;
import org.apache.hadoop.hive.metastore.api.InvalidObjectException;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NotNullConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.SQLNotNullConstraint;
import org.apache.hadoop.hive.metastore.api.SQLPrimaryKey;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.client.builder.DatabaseBuilder;
import org.apache.hadoop.hive.metastore.client.builder.GetPartitionsArgs;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.dbinstall.rules.DatabaseRule;
import org.apache.hadoop.hive.metastore.dbinstall.rules.Derby;
import org.apache.hadoop.hive.metastore.tools.ColumnDeduplicator;
import org.apache.hadoop.hive.metastore.tools.MetaToolObjectStore;
import org.apache.hadoop.hive.metastore.utils.TestTxnDbUtil;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.nio.file.Files;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.hadoop.hive.metastore.Warehouse.DEFAULT_CATALOG_NAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@Category(MetastoreUnitTest.class)
public class TestHMSColumnDescriptorReuse {

  private ObjectStore objectStore = null;
  private Configuration conf;

  // Modify to try out with different databases.
  // Keep it on Derby once you commit your change. It makes the test execution faster.
  private final DatabaseRule db = new Derby(true);

  @Before
  public void setUp() throws Exception {
    db.before();
    db.install();

    conf = MetastoreConf.newMetastoreConf();
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.CONNECT_URL_KEY, db.getJdbcUrl());
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.CONNECTION_DRIVER, db.getJdbcDriver());
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.CONNECTION_USER_NAME, db.getHiveUser());
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.PWD, db.getHivePassword());
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.AUTO_CREATE_ALL, false);

    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.HIVE_IN_TEST, true);
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, true);

    MetaStoreTestUtils.setConfForStandloneMode(conf);

    objectStore = new ObjectStore();
    objectStore.setConf(conf);
    HMSHandler.createDefaultCatalog(objectStore, new Warehouse(conf));
    Database db = new DatabaseBuilder()
            .setName("default")
            .setDescription("description")
            .setLocation("locationurl")
            .build(conf);
    objectStore.createDatabase(db);
  }

  @After
  public void tearDown() {
    if (objectStore != null) {
      objectStore.shutdown();
    }
    // The PersistenceManagerFactory and its connection pools are static and survive across tests,
    // as the JDBC url is the same. Close them before dropping the in-memory Derby database, otherwise
    // the pool silently re-creates an empty database (create=true) that races with the next schema init.
    PersistenceManagerProvider.closePmfIfNeeded(false, true);
    PersistenceManagerProvider.closePmfIfNeeded(true, true);
    db.after();
  }

  @Test
  public void testReuseAfterSimpleSchemaEvolution() throws Exception {
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    objectStore.addPartition(newPart(tbl1, "US"));

    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl2 = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));

    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
    objectStore.addPartition(newPart(tbl2, "Italy"));

    objectStore.addPartition(newPart(tbl2, "Hungary"));
    objectStore.addPartition(newPart(tbl1, "Ukraine"));

    assertEquals(2, countColumnDescriptors());
  }

  @Test
  public void testAddPartitionAlterAddPartition() throws MetaException, InvalidObjectException {
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    objectStore.addPartition(newPart(tbl1, "US"));
    objectStore.addPartition(newPart(tbl1, "Greece"));
    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");

    Table tbl2 = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
    objectStore.addPartition(newPart(tbl2, "Italy"));

    // Mimics replication scenario where we are adding partitions to the "same" table but with a different schema.
    // The tbl1 is using the old storage descriptor so "Germany" and "Belgium" partitions will have the old schema
    // And will lead to "duplicate" entries in "CDS" and "COLUMNS_V2" tables.
    objectStore.addPartition(newPart(tbl1, "Germany"));
    objectStore.addPartition(newPart(tbl1, "Belgium"));

    // On the other hand the addition of a partition to the table with the new schema is successfully using the
    // existing storage/column descriptors
    objectStore.addPartition(newPart(tbl2, "England"));

    assertEquals(2, countColumnDescriptors());
  }

  @Test
  public void testCascadeSharesTableColumnDescriptorViaDirectSql() throws Exception {
    checkCascadeSharesTableColumnDescriptor(true);
  }

  @Test
  public void testCascadeSharesTableColumnDescriptorViaJdo() throws Exception {
    checkCascadeSharesTableColumnDescriptor(false);
  }

  /**
   * Mimics ALTER TABLE ... CASCADE as HiveAlterHandler runs it: alter the table, then alter the
   * partitions in more than one alterPartitions call (one per batch). Every partition should end
   * up on the table's CD, not on one new CD per batch.
   */
  private void checkCascadeSharesTableColumnDescriptor(boolean tryDirectSql) throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.TRY_DIRECT_SQL, tryDirectSql);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    for (String value : Arrays.asList("US", "Greece", "Italy", "Germany")) {
      objectStore.addPartition(newPart(tbl1, value));
    }
    assertEquals(1, countColumnDescriptors());

    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl2 = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
    alterPartitions(tbl2, "US", "Greece");
    alterPartitions(tbl2, "Italy", "Germany");

    assertEquals(1, countColumnDescriptors());
    assertAllPartitionsUseTableColumnDescriptor(4);
    assertPartitionColumns(tbl2.getSd().getCols(), "US", "Greece", "Italy", "Germany");
  }

  @Test
  public void testCascadeHealsFragmentedColumnDescriptors() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    // Partitions added with a schema that differs from the table's each get a CD of their own:
    // this is the shape of tables whose partitions were cascaded before HIVE-29042 or replicated.
    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl2 = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
    for (String value : Arrays.asList("US", "Greece", "Italy")) {
      objectStore.addPartition(newPart(tbl1, value));
    }
    assertEquals(4, countColumnDescriptors());

    FieldSchema address = new FieldSchema("address", ColumnType.STRING_TYPE_NAME, "");
    Table tbl3 = newTable(Arrays.asList(id, fname, lname, address), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl3, null);
    alterPartitions(tbl3, "US", "Greece", "Italy");

    // The old per-partition CDs are dropped once nothing references them.
    assertEquals(1, countColumnDescriptors());
    assertAllPartitionsUseTableColumnDescriptor(3);
    assertPartitionColumns(tbl3.getSd().getCols(), "US", "Greece", "Italy");
  }

  @Test
  public void testAlterPartitionToOtherSchemaKeepsOwnColumnDescriptor() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    objectStore.addPartition(newPart(tbl1, "US"));
    objectStore.addPartition(newPart(tbl1, "Greece"));

    // Partition-level schema evolution: the partition must not be pointed at the table's CD.
    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    Table partSchema = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));
    alterPartitions(partSchema, "US");

    assertEquals(2, countColumnDescriptors());
    assertPartitionColumns(tbl1.getSd().getCols(), "Greece");
    assertPartitionColumns(partSchema.getSd().getCols(), "US");
  }

  /**
   * Partitions that share an old CD whose columns are the table's again, e.g. after ALTER TABLE
   * without CASCADE and back: the table has a CD of its own, the partitions stay on the old one.
   */
  private Table createTableWithPartitionsOnOldColumnDescriptor(FieldSchema... cols) throws Exception {
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");
    Table tbl1 = newTable(Arrays.asList(cols), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    for (String value : Arrays.asList("US", "Greece", "Italy")) {
      objectStore.addPartition(newPart(tbl1, value));
    }
    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    List<FieldSchema> wider = new ArrayList<>(Arrays.asList(cols));
    wider.add(lname);
    Table tbl2 = newTable(wider, Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
    Table tbl3 = newTable(Arrays.asList(cols), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl3, null);
    // The table's CD and the old CD the partitions still share.
    assertEquals(2, countColumnDescriptors());
    return tbl3;
  }

  @Test
  public void testAlterPartitionsKeepingTableColumnsMovesToTableColumnDescriptor() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl = createTableWithPartitionsOnOldColumnDescriptor(id, fname);

    // The columns don't change (as in a stats update), but they are the table's: as on the JDO path,
    // the partitions move to the table's CD and the old CD is dropped.
    alterPartitions(tbl, "US", "Greece", "Italy");

    assertEquals(1, countColumnDescriptors());
    assertAllPartitionsUseTableColumnDescriptor(3);
    assertPartitionColumns(tbl.getSd().getCols(), "US", "Greece", "Italy");
  }

  @Test
  public void testAlterPartitionsFromSharedColumnDescriptorToDifferentSchemas() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl = createTableWithPartitionsOnOldColumnDescriptor(id, fname);

    // In one call, partitions that share an old CD keep the table's columns or get other ones.
    // Moving the first to the table's CD must not give the others the table's columns.
    FieldSchema address = new FieldSchema("address", ColumnType.STRING_TYPE_NAME, "");
    Table otherSchema = newTable(Arrays.asList(id, fname, address), tbl.getPartitionKeys());
    List<Partition> parts = Arrays.asList(newPart(tbl, "US"), newPart(otherSchema, "Greece"),
        newPart(tbl, "Italy"));
    List<List<String>> partVals = new ArrayList<>();
    for (Partition part : parts) {
      partVals.add(part.getValues());
    }
    Deadline.registerIfNot(30 * 1000);
    Deadline.startTimer("alterPartitions");
    try {
      objectStore.alterPartitions(DEFAULT_CATALOG_NAME, tbl.getDbName(), tbl.getTableName(), partVals, parts,
          -1, null);
    } finally {
      Deadline.stopTimer();
    }

    assertPartitionColumns(tbl.getSd().getCols(), "US", "Italy");
    assertPartitionColumns(otherSchema.getSd().getCols(), "Greece");
    // The table's CD, shared by US and Italy, and Greece's own; the old CD is dropped.
    assertEquals(2, countColumnDescriptors());
  }

  @Test
  public void testAlterPartitionKeepingOwnColumnsKeepsColumnDescriptor() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");
    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    objectStore.addPartition(newPart(tbl1, "US"));
    // ALTER TABLE ... ADD COLUMNS without CASCADE: the partition keeps the old columns on its CD.
    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl2 = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
    long partId = lookupPartitionId("country=US");
    long cdId = lookupPartitionCdId(partId);

    // Alters that keep the partition's columns, e.g. stats updates, leave it on its CD: its columns
    // are not the table's, so there is no CD to move it to.
    for (int i = 0; i < 3; i++) {
      alterPartitions(tbl1, "US");
    }

    assertEquals(cdId, lookupPartitionCdId(partId));
    assertEquals(2, countColumnDescriptors());
    assertPartitionColumns(tbl1.getSd().getCols(), "US");
  }

  /**
   * ALTER TABLE ... CASCADE as HiveServer2 sends it: one alter_table call with the CASCADE flag,
   * which HiveAlterHandler turns into alterTable plus one alterPartitions call per batch, all in
   * one transaction.
   */
  @Test
  public void testCascadeThroughMetastoreApiSharesTableColumnDescriptor() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.TRY_DIRECT_SQL, true);
    MetastoreConf.setLongVar(conf, MetastoreConf.ConfVars.BATCH_RETRIEVE_MAX, 2);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    tbl1.getSd().setLocation(Files.createTempDirectory("person").toUri().toString());
    try (HiveMetaStoreClient client = new HiveMetaStoreClient(conf)) {
      client.createTable(tbl1);
      for (String value : Arrays.asList("US", "Greece", "Italy", "Germany")) {
        client.add_partition(newPart(tbl1, value));
      }

      FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
      Table tbl2 = tbl1.deepCopy();
      tbl2.getSd().setCols(Arrays.asList(id, fname, lname));
      EnvironmentContext cascade = new EnvironmentContext();
      cascade.putToProperties(StatsSetupConst.CASCADE, StatsSetupConst.TRUE);
      client.alter_table_with_environmentContext(tbl1.getDbName(), tbl1.getTableName(), tbl2, cascade);
    }

    // Without reusing the table's CD this was 3: the table's, plus one new CD per batch of 2.
    assertEquals(1, countColumnDescriptors());
    assertAllPartitionsUseTableColumnDescriptor(4);
  }

  @Test
  public void testAlterPartitionsKeepsTableConstraintsViaDirectSql() throws Exception {
    checkAlterPartitionKeepsTableConstraints(true, false, false);
  }

  @Test
  public void testAlterPartitionsKeepsTableConstraintsViaJdo() throws Exception {
    checkAlterPartitionKeepsTableConstraints(false, false, false);
  }

  @Test
  public void testAlterPartitionKeepsTableConstraints() throws Exception {
    checkAlterPartitionKeepsTableConstraints(true, false, true);
  }

  @Test
  public void testAlterPartitionsAfterCascadeKeepsTableConstraints() throws Exception {
    checkAlterPartitionKeepsTableConstraints(true, true, false);
  }

  @Test
  public void testAlterPartitionsAfterCascadeKeepsTableConstraintsViaJdo() throws Exception {
    checkAlterPartitionKeepsTableConstraints(false, true, false);
  }

  /**
   * Partitions on the table's CD, as when they are added with its columns or after a CASCADE: one of
   * them gets columns of its own and is then dropped. The table's constraints must stay on the
   * table's CD, not follow the partition to its new CD and be lost with it.
   */
  private void checkAlterPartitionKeepsTableConstraints(boolean tryDirectSql, boolean cascade,
      boolean singleAlter) throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.TRY_DIRECT_SQL, tryDirectSql);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");
    Table tbl = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl);
    addTableConstraints();
    objectStore.addPartition(newPart(tbl, "US"));
    objectStore.addPartition(newPart(tbl, "Greece"));
    if (cascade) {
      tbl = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));
      objectStore.alterTable(DEFAULT_CATALOG_NAME, "default", "person", tbl, null);
      alterPartitions(tbl, "US", "Greece");
      assertAllPartitionsUseTableColumnDescriptor(2);
    }
    assertConstraintsOnTableColumnDescriptor();

    // Partition-level schema change that keeps id and fname, which the constraints are on.
    FieldSchema address = new FieldSchema("address", ColumnType.STRING_TYPE_NAME, "");
    List<FieldSchema> partCols = new ArrayList<>(tbl.getSd().getCols());
    partCols.add(address);
    Table partSchema = newTable(partCols, Collections.singletonList(country));
    if (singleAlter) {
      objectStore.alterPartition(DEFAULT_CATALOG_NAME, "default", "person", Collections.singletonList("US"),
          newPart(partSchema, "US"), null);
    } else {
      alterPartitions(partSchema, "US");
    }
    assertPartitionColumns(partCols, "US");
    assertConstraintsOnTableColumnDescriptor();

    Deadline.registerIfNot(30 * 1000);
    Deadline.startTimer("dropPartition");
    try {
      objectStore.dropPartition(DEFAULT_CATALOG_NAME, "default", "person", "country=US");
    } finally {
      Deadline.stopTimer();
    }
    assertConstraintsOnTableColumnDescriptor();
    assertTableConstraintColumns();
  }

  @Test
  public void testAlterTableMovesConstraintsToNewColumnDescriptor() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");
    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    addTableConstraints();
    objectStore.addPartition(newPart(tbl1, "US"));

    // ALTER TABLE ... ADD COLUMNS without CASCADE: the table moves to a new CD, and its constraints
    // with it, at the columns' indexes in the new CD.
    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl2 = newTable(Arrays.asList(lname, id, fname), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, "default", "person", tbl2, null);

    assertEquals(2, countColumnDescriptors());
    assertConstraintsOnTableColumnDescriptor();
    assertTableConstraintColumns();
  }

  @Test
  public void testConstraintsOnPartitionCdFollowPartitionViaDirectSql() throws Exception {
    checkConstraintsOnPartitionCd(true, false);
  }

  @Test
  public void testConstraintsOnPartitionCdFollowPartitionViaJdo() throws Exception {
    checkConstraintsOnPartitionCd(false, false);
  }

  @Test
  public void testConstraintsOnPartitionCdReturnToTableCdViaDirectSql() throws Exception {
    checkConstraintsOnPartitionCd(true, true);
  }

  @Test
  public void testConstraintsOnPartitionCdReturnToTableCdViaJdo() throws Exception {
    checkConstraintsOnPartitionCd(false, true);
  }

  /**
   * Older versions moved the table's constraints to a partition's CD when the partition left the
   * table's CD. When such a partition moves to another CD, the constraints still follow it, so they
   * are not deleted with its old CD; if it moves back to the table's CD, they are back on the table's.
   */
  private void checkConstraintsOnPartitionCd(boolean tryDirectSql, boolean backToTableColumns)
      throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.TRY_DIRECT_SQL, tryDirectSql);
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema address = new FieldSchema("address", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema zip = new FieldSchema("zip", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");
    List<FieldSchema> partCountry = Collections.singletonList(country);
    Table tbl = newTable(Arrays.asList(id, fname), partCountry);
    objectStore.createTable(tbl);
    addTableConstraints();
    objectStore.addPartition(newPart(tbl, "US"));
    objectStore.addPartition(newPart(tbl, "Greece"));
    alterPartitions(newTable(Arrays.asList(id, fname, address), partCountry), "US");
    // Put the constraints where older versions left them: on US's CD.
    try (Connection c = TestTxnDbUtil.getConnection(conf);
        PreparedStatement ps = c.prepareStatement("UPDATE \"KEY_CONSTRAINTS\" SET \"PARENT_CD_ID\" = "
            + lookupPartitionCdId(lookupPartitionId("country=US")))) {
      assertEquals(2, ps.executeUpdate());
    }

    List<FieldSchema> usCols = backToTableColumns ? Arrays.asList(id, fname) : Arrays.asList(id, fname, address, zip);
    alterPartitions(newTable(usCols, partCountry), "US");
    assertPartitionColumns(usCols, "US");
    if (backToTableColumns) {
      assertConstraintsOnTableColumnDescriptor();
    } else {
      assertConstraintsOnColumnDescriptor(lookupPartitionCdId(lookupPartitionId("country=US")));
    }
    assertTableConstraintColumns();
  }

  /** A primary key on id and a NOT NULL constraint on fname for the person table. */
  private void addTableConstraints() throws Exception {
    SQLPrimaryKey pk = new SQLPrimaryKey("default", "person", "id", 1, "person_pk", false, false, false);
    pk.setCatName(DEFAULT_CATALOG_NAME);
    objectStore.addPrimaryKeys(new ArrayList<>(Collections.singletonList(pk)));
    SQLNotNullConstraint nn = new SQLNotNullConstraint(DEFAULT_CATALOG_NAME, "default", "person", "fname",
        "person_nn", false, false, false);
    objectStore.addNotNullConstraints(new ArrayList<>(Collections.singletonList(nn)));
  }

  private void assertTableConstraintColumns() throws Exception {
    PrimaryKeysRequest pkRequest = new PrimaryKeysRequest("default", "person");
    pkRequest.setCatName(DEFAULT_CATALOG_NAME);
    List<String> pkCols = new ArrayList<>();
    objectStore.getPrimaryKeys(pkRequest).forEach(pk -> pkCols.add(pk.getColumn_name()));
    assertEquals(Collections.singletonList("id"), pkCols);

    List<String> nnCols = new ArrayList<>();
    objectStore.getNotNullConstraints(new NotNullConstraintsRequest(DEFAULT_CATALOG_NAME, "default", "person"))
        .forEach(nn -> nnCols.add(nn.getColumn_name()));
    assertEquals(Collections.singletonList("fname"), nnCols);
  }

  /** Both constraints of the person table refer to the table's CD. */
  private void assertConstraintsOnTableColumnDescriptor() throws Exception {
    try (Connection c = TestTxnDbUtil.getConnection(conf);
        PreparedStatement ps = c.prepareStatement(
            "SELECT k.\"CONSTRAINT_NAME\", k.\"PARENT_CD_ID\", s.\"CD_ID\" FROM \"KEY_CONSTRAINTS\" k "
                + "JOIN \"TBLS\" t ON k.\"PARENT_TBL_ID\" = t.\"TBL_ID\" "
                + "JOIN \"SDS\" s ON t.\"SD_ID\" = s.\"SD_ID\" "
                + "WHERE t.\"TBL_NAME\" = 'person'");
        ResultSet rs = ps.executeQuery()) {
      int constraints = 0;
      while (rs.next()) {
        constraints++;
        assertEquals(rs.getString(1) + " should be on the table's CD", rs.getLong(3), rs.getLong(2));
      }
      assertEquals(2, constraints);
    }
  }

  private void assertConstraintsOnColumnDescriptor(long cdId) throws Exception {
    try (Connection c = TestTxnDbUtil.getConnection(conf);
        PreparedStatement ps = c.prepareStatement(
            "SELECT COUNT(*) FROM \"KEY_CONSTRAINTS\" WHERE \"PARENT_CD_ID\" = " + cdId);
        ResultSet rs = ps.executeQuery()) {
      assertTrue(rs.next());
      assertEquals(2, rs.getInt(1));
    }
  }

  private void alterPartitions(Table tbl, String... values) throws Exception {
    List<List<String>> partVals = new ArrayList<>();
    List<Partition> parts = new ArrayList<>();
    for (String value : values) {
      partVals.add(Collections.singletonList(value));
      parts.add(newPart(tbl, value));
    }
    Deadline.registerIfNot(30 * 1000);
    Deadline.startTimer("alterPartitions");
    try {
      objectStore.alterPartitions(DEFAULT_CATALOG_NAME, tbl.getDbName(), tbl.getTableName(), partVals, parts,
          -1, null);
    } finally {
      Deadline.stopTimer();
    }
  }

  private void assertPartitionColumns(List<FieldSchema> expected, String... values) throws Exception {
    GetPartitionsByNamesRequest request = new GetPartitionsByNamesRequest("default", "person");
    List<String> names = new ArrayList<>();
    for (String value : values) {
      names.add("country=" + value);
    }
    request.setNames(names);
    Deadline.registerIfNot(30 * 1000);
    Deadline.startTimer("assertPartitionColumns");
    try {
      List<Partition> partitions = objectStore.getPartitionsByNames("hive", "default", "person",
          GetPartitionsArgs.from(request));
      assertEquals(values.length, partitions.size());
      for (Partition p : partitions) {
        assertEquals(p.getValues().toString(), expected, p.getSd().getCols());
      }
    } finally {
      Deadline.stopTimer();
    }
  }

  private void assertAllPartitionsUseTableColumnDescriptor(int expectedPartitions) throws Exception {
    try (Connection c = TestTxnDbUtil.getConnection(conf);
        PreparedStatement ps = c.prepareStatement(
            "SELECT ps.\"CD_ID\", ts.\"CD_ID\" FROM \"PARTITIONS\" p "
                + "JOIN \"SDS\" ps ON p.\"SD_ID\" = ps.\"SD_ID\" "
                + "JOIN \"TBLS\" t ON p.\"TBL_ID\" = t.\"TBL_ID\" "
                + "JOIN \"SDS\" ts ON t.\"SD_ID\" = ts.\"SD_ID\" "
                + "WHERE t.\"TBL_NAME\" = 'person'");
        ResultSet rs = ps.executeQuery()) {
      int partitions = 0;
      while (rs.next()) {
        partitions++;
        assertEquals("partition CD_ID should be the table's", rs.getLong(2), rs.getLong(1));
      }
      assertEquals(expectedPartitions, partitions);
    }
  }

  @Test
  public void testNoReusableColumnDescriptors() throws MetaException, InvalidObjectException {
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    objectStore.addPartition(newPart(tbl1, "US"));

    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl2 = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));

    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
    objectStore.addPartition(newPart(tbl2, "Italy"));

    FieldSchema address = new FieldSchema("address", ColumnType.STRING_TYPE_NAME, "");
    Table tbl3 = newTable(Arrays.asList(id, fname, lname, address), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl3, null);
    objectStore.addPartition(newPart(tbl3, "Hungary"));

    assertEquals(3, countColumnDescriptors());
  }

  @Test
  public void testDeduplicateColumnDescriptorsTool() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);

    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    objectStore.addPartition(newPart(tbl1, "US"));
    objectStore.addPartition(newPart(tbl1, "Greece"));
    int cdsBeforeDedup = countColumnDescriptors();
    assertTrue(cdsBeforeDedup == 1);

    AtomicReference<String> progress = new AtomicReference<>();
    MetaToolObjectStore metaToolStore = new MetaToolObjectStore();
    metaToolStore.setConf(conf);
    Deadline.registerIfNot(30 * 1000);
    Deadline.startTimer("testDeduplicateColumnDescriptorsTool");
    try {
      MetaToolObjectStore.DedupColumnsResult result = metaToolStore.dedupColumns(null, "default", "person", progress,
          false, false, false);
      assertEquals(0, result.getTablesWithDuplicates());
      assertEquals(0, result.getTablesValidated());

      FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
      Table tbl2 = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));
      objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
      objectStore.addPartition(newPart(tbl2, "Italy"));
      objectStore.addPartition(newPart(tbl1, "Germany"));
      objectStore.addPartition(newPart(tbl1, "Belgium"));
      objectStore.addPartition(newPart(tbl2, "England"));
      cdsBeforeDedup = countColumnDescriptors();
      assertTrue(cdsBeforeDedup > 2);
      Table table = objectStore.getTable("hive", "default", "person");
      assertFalse(table.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));

      result = metaToolStore.dedupColumns(null, "default", "person", progress, false, false, false);
      assertTrue(result.getStorageDescriptorsUpdated() > 0);
      assertEquals(1, result.getTablesValidated());
      assertEquals(2, countColumnDescriptors());
      assertNotNull(progress.get());
      table = objectStore.getTable("hive", "default", "person");
      assertTrue(table.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));

      result = metaToolStore.dedupColumns(null, "default", "person", progress, false, false, false);
      assertEquals(0, result.getStorageDescriptorsUpdated());
      assertEquals(0, result.getTablesValidated());

      result = metaToolStore.dedupColumns(null, "default", "person", progress, false, false, true);
      assertEquals(0, result.getStorageDescriptorsUpdated());
      table = objectStore.getTable("hive", "default", "person");
      // the marker has been cleaned
      assertFalse(table.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));

      result = metaToolStore.dedupColumns(null, "default", "person", progress, false, false, true);
      assertEquals(0, result.getStorageDescriptorsUpdated());
      table = objectStore.getTable("hive", "default", "person");
      assertFalse(table.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));

      Deadline.registerIfNot(30 * 1000);
      Deadline.startTimer("testDeduplicateColumnDescriptorsTool");
      GetPartitionsByNamesRequest request = new GetPartitionsByNamesRequest("default", "person");
      request.setNames(List.of("country=Germany", "country=Belgium", "country=Greece", "country=US"));
      List<Partition> partitions = objectStore.getPartitionsByNames("hive", "default", "person",
          GetPartitionsArgs.from(request));
      assertEquals(4, partitions.size());
      assertTrue(partitions.stream().allMatch(p -> tbl1.getSd().getCols().equals(p.getSd().getCols())));

      request.setNames(List.of("country=Italy", "country=England"));
      partitions = objectStore.getPartitionsByNames("hive", "default", "person", GetPartitionsArgs.from(request));
      assertEquals(2, partitions.size());
      assertTrue(partitions.stream().allMatch(p -> tbl2.getSd().getCols().equals(p.getSd().getCols())));
    } finally {
      Deadline.stopTimer();
    }
  }

  @Test
  public void testColDupGetTable() throws Exception {
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");
    Table tbl = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl);
    long tableId = objectStore.getTable("hive", "default", "person").getId();

    MetaToolObjectStore metaToolStore = new MetaToolObjectStore();
    metaToolStore.setConf(conf);
    ColumnDeduplicator deduplicator =
        new ColumnDeduplicator(metaToolStore.createRawStoreBundle(), null, false, false, false);
    assertNull(getTableInTrx(metaToolStore, deduplicator, 9_999_999_999L));
    ColumnDeduplicator.TableInfo tableInfo = getTableInTrx(metaToolStore, deduplicator, tableId);
    assertNotNull(tableInfo);
    assertEquals("person", tableInfo.tableName().getTable());
    // Looking up the table doesn't mark it, the marker is only added once the table has been processed
    tbl = objectStore.getTable("hive", "default", "person");
    assertFalse(tbl.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));

    Table newTable = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    newTable.setTableName("person1");
    objectStore.createTable(newTable);
    long person1TableId = objectStore.getTable("hive", "default", "person1").getId();

    // Process the table "person", it has no duplicates but should be marked, and be skipped afterwards
    objectStore.addPartition(newPart(tbl, "US"));
    Deadline.registerIfNot(30 * 1000);
    Deadline.startTimer("testColDupGetTable");
    try {
      MetaToolObjectStore.DedupColumnsResult result =
          metaToolStore.dedupColumns(null, "default", "person", new AtomicReference<>(), false, false, false);
      assertNull(result.getException());
      assertEquals(1, result.getTablesScanned());
    } finally {
      Deadline.stopTimer();
    }
    tbl = objectStore.getTable("hive", "default", "person");
    assertTrue(tbl.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));
    assertNull(getTableInTrx(metaToolStore, deduplicator, tableId));

    // A dry run of the clean-up shouldn't remove the marker
    ColumnDeduplicator dryRunCleaner =
        new ColumnDeduplicator(metaToolStore.createRawStoreBundle(), null, true, false, true);
    assertNull(getTableInTrx(metaToolStore, dryRunCleaner, tableId));
    tbl = objectStore.getTable("hive", "default", "person");
    assertTrue(tbl.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));

    // Marker should be cleared
    deduplicator =
        new ColumnDeduplicator(metaToolStore.createRawStoreBundle(), null, false, false, true);
    assertNull(getTableInTrx(metaToolStore, deduplicator, tableId));
    tbl = objectStore.getTable("hive", "default", "person");
    assertFalse(tbl.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));

    // A table without the deduplication marker shouldn't be affected
    newTable = objectStore.getTable("hive", "default", "person1");
    assertFalse(newTable.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));
    assertNull(getTableInTrx(metaToolStore, deduplicator, person1TableId));
    newTable = objectStore.getTable("hive", "default", "person1");
    assertFalse(newTable.getParameters().containsKey(ColumnDeduplicator.COLUMN_DEDUPLICATOR_MARKER));
  }

  private static ColumnDeduplicator.TableInfo getTableInTrx(MetaToolObjectStore store,
      ColumnDeduplicator deduplicator, long tableId) {
    boolean committed = false;
    store.openTransaction();
    try {
      ColumnDeduplicator.TableInfo tableInfo = deduplicator.getTable(tableId);
      committed = store.commitTransaction();
      return tableInfo;
    } finally {
      if (!committed) {
        store.rollbackTransaction();
      }
    }
  }

  @Test
  public void testValidateTableAfterDedupReloadsPartitionById() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    createTableWithDuplicateColumnDescriptors();
    long partId = lookupPartitionId("country=Germany");
    List<FieldSchema> cols = Arrays.asList(
        new FieldSchema("id", ColumnType.STRING_TYPE_NAME, ""),
        new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, ""));

    validate(Collections.singletonList(new ColumnDeduplicator.PartitionSchemaSnapshot(
        partId, lookupPartitionCdId(partId), cols)));
  }

  @Test
  public void testValidateTableAfterDedupDetectsCdRemapFailure() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    createTableWithDuplicateColumnDescriptors();
    long partId = lookupPartitionId("country=Germany");
    List<FieldSchema> cols = Arrays.asList(
        new FieldSchema("id", ColumnType.STRING_TYPE_NAME, ""),
        new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, ""));

    List<ColumnDeduplicator.PartitionSchemaSnapshot> snapshots = Collections.singletonList(
        new ColumnDeduplicator.PartitionSchemaSnapshot(partId, -1L, cols));

    MetaException ex = assertThrows(MetaException.class, () -> validate(snapshots));
    assertTrue(ex.getMessage().contains("expected canonical CD"));
  }

  @Test
  public void testValidateTableAfterDedupDetectsSchemaChange() throws Exception {
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.PARTITION_REUSE_COLUMN_DESCRIPTORS, false);
    createTableWithDuplicateColumnDescriptors();
    long partId = lookupPartitionId("country=Germany");

    List<ColumnDeduplicator.PartitionSchemaSnapshot> snapshots = Collections.singletonList(
        new ColumnDeduplicator.PartitionSchemaSnapshot(partId, lookupPartitionCdId(partId),
            Collections.singletonList(new FieldSchema("unexpected", ColumnType.STRING_TYPE_NAME, ""))));

    MetaException ex = assertThrows(MetaException.class, () -> validate(snapshots));
    assertTrue(ex.getMessage().contains("column schema changed for partition " + partId));
  }

  private int createTableWithDuplicateColumnDescriptors() throws Exception {
    FieldSchema id = new FieldSchema("id", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema fname = new FieldSchema("fname", ColumnType.STRING_TYPE_NAME, "");
    FieldSchema country = new FieldSchema("country", ColumnType.STRING_TYPE_NAME, "");

    Table tbl1 = newTable(Arrays.asList(id, fname), Collections.singletonList(country));
    objectStore.createTable(tbl1);
    objectStore.addPartition(newPart(tbl1, "US"));
    objectStore.addPartition(newPart(tbl1, "Greece"));

    FieldSchema lname = new FieldSchema("lname", ColumnType.STRING_TYPE_NAME, "");
    Table tbl2 = newTable(Arrays.asList(id, fname, lname), Collections.singletonList(country));
    objectStore.alterTable(DEFAULT_CATALOG_NAME, tbl1.getDbName(), tbl1.getTableName(), tbl2, null);
    objectStore.addPartition(newPart(tbl2, "Italy"));
    objectStore.addPartition(newPart(tbl1, "Germany"));
    objectStore.addPartition(newPart(tbl1, "Belgium"));
    objectStore.addPartition(newPart(tbl2, "England"));

    return countColumnDescriptors();
  }

  private long lookupPartitionId(String partName) throws Exception {
    try (Connection c = TestTxnDbUtil.getConnection(conf);
        PreparedStatement ps = c.prepareStatement(
            "SELECT \"PART_ID\" FROM \"PARTITIONS\" WHERE \"PART_NAME\" = ?")) {
      ps.setString(1, partName);
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) {
          throw new IllegalStateException("Partition not found: " + partName);
        }
        return rs.getLong(1);
      }
    }
  }

  private long lookupPartitionCdId(long partId) throws Exception {
    try (Connection c = TestTxnDbUtil.getConnection(conf);
        PreparedStatement ps = c.prepareStatement(
            "SELECT s.\"CD_ID\" FROM \"PARTITIONS\" p JOIN \"SDS\" s ON p.\"SD_ID\" = s.\"SD_ID\" "
                + "WHERE p.\"PART_ID\" = ?")) {
      ps.setLong(1, partId);
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) {
          throw new IllegalStateException("Partition CD not found: " + partId);
        }
        return rs.getLong(1);
      }
    }
  }

  private void validate(List<ColumnDeduplicator.PartitionSchemaSnapshot> snapshots)
      throws Exception {
    ColumnDeduplicator deduplicator =
        new ColumnDeduplicator(objectStore.createRawStoreBundle(), null, false, false, false);
    ColumnDeduplicator.TableInfo tableInfo = new ColumnDeduplicator.TableInfo(0L, 0L, new TableName("hive", "default", "person"));
    deduplicator.validateTableAfterDedup(tableInfo, snapshots);
  }

  private int countColumnDescriptors() {
    try(Connection c = TestTxnDbUtil.getConnection(conf)){
      try(ResultSet rs = c.prepareStatement("SELECT COUNT(*) FROM \"CDS\"").executeQuery()) {
        rs.next();
        return rs.getInt(1);
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static Table newTable(List<FieldSchema> columns, List<FieldSchema> partCols) {
    int timeSec = (int) (System.currentTimeMillis() / 1000);

    StorageDescriptor sd = new StorageDescriptor(columns,
            "/fake/location/person",
            "org.apache.hadoop.mapred.TextInputFormat",
            "org.apache.hadoop.mapred.MapFileOutputFormat",
            false,
            0,
            new SerDeInfo("SerDeName", "serializationLib", null),
            null,
            null,
            null);

    Map<String, String> tableParams = new HashMap<>();
    tableParams.put("EXTERNAL", "false");

    return
            new Table("person", "default", "owner", timeSec, timeSec, 3, sd, partCols,
                    tableParams, null, null, "MANAGED_TABLE");
  }

  private static Partition newPart(Table tbl, String value) {
    int timeSec = (int) (System.currentTimeMillis() / 1000);
    Map<String, String> partitionParams = new HashMap<>();

    partitionParams.put("PARTITION_LEVEL_PRIVILEGE", "true");
    StorageDescriptor psd = tbl.getSd().deepCopy();
    psd.setLocation(psd.getLocation() + "/" + value);
    Partition p = new Partition(
        Collections.singletonList(value),
        tbl.getDbName(),
        tbl.getTableName(),
        timeSec,
        timeSec,
        psd,
        partitionParams);
    p.setCatName(DEFAULT_CATALOG_NAME);

    return p;
  }
}
