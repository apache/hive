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

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.mr.TestHelper;
import org.apache.iceberg.mr.hive.test.TestTables.TestTableType;
import org.apache.iceberg.mr.hive.test.concurrent.WithMockedStorageHandler;
import org.apache.iceberg.mr.hive.test.utils.HiveIcebergStorageHandlerTestUtils;
import org.apache.iceberg.mr.hive.test.utils.HiveIcebergTestUtils;
import org.apache.iceberg.types.Types;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runners.Parameterized.Parameters;

import static org.apache.iceberg.types.Types.NestedField.required;

@WithMockedStorageHandler
public class TestConflictingDataFiles extends HiveIcebergStorageHandlerWithEngineBase {

  public static final String STORAGE_HANDLER_STUB =
      "'org.apache.iceberg.mr.hive.test.concurrent.HiveIcebergStorageHandlerStub'";

  private static final String DELETE_WITH_UNFILTERED_TARGET_SCAN =
      "DELETE FROM customers WHERE customer_id IN " +
          "(SELECT customer_id FROM customers WHERE last_name = 'Taylor') OR first_name = 'Bob'";

  private static final String SELF_MERGE_INSERT =
      "MERGE INTO customers t USING (SELECT customer_id + 100 AS customer_id, first_name, 'New' AS last_name " +
          "FROM customers WHERE last_name = 'Taylor') s ON t.customer_id = s.customer_id " +
          "WHEN NOT MATCHED THEN INSERT VALUES (s.customer_id, s.first_name, s.last_name)";

  @Parameters(name = "fileFormat={0}, catalog={1}, isVectorized={2}, formatVersion={3}")
  public static Collection<Object[]> parameters() {
    return HiveIcebergStorageHandlerWithEngineBase.getParameters(p ->
        p.fileFormat() == FileFormat.PARQUET &&
        p.testTableType() == TestTableType.HIVE_CATALOG &&
        p.isVectorized());
  }

  @Before
  public void setUpTables() {
    PartitionSpec spec =
        PartitionSpec.builderFor(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA).identity("last_name")
            .bucket("customer_id", 16).build();

    // create and insert an initial batch of records
    testTables.createTable(shell, "customers", HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA,
        spec, fileFormat, HiveIcebergStorageHandlerTestUtils.OTHER_CUSTOMER_RECORDS_2,
        formatVersion, Collections.emptyMap(), STORAGE_HANDLER_STUB);

    // insert one more batch so that we have multiple data files within the same partition
    shell.executeStatement(testTables.getInsertQuery(HiveIcebergStorageHandlerTestUtils.OTHER_CUSTOMER_RECORDS_1,
        TableIdentifier.of("default", "customers"), false));
  }

  @Test
  public void testSingleFilterUpdate() throws Exception {
    Assume.assumeTrue(formatVersion >= 2);

    String[][] sql = new String[][]{
        {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Taylor'"
        }, {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Donnel'"
        }};
    executeConcurrentlyNoRetry(sql);

    List<Object[]> objects =
        shell.executeStatement("SELECT * FROM customers ORDER BY customer_id, last_name, first_name");
    Assert.assertEquals(12, objects.size());
    List<Record> expected = TestHelper.RecordsBuilder.newInstance(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA)
        .add(1L, "Joanna", "Pierce")
        .add(1L, "Changed", "Taylor")
        .add(2L, "Changed", "Donnel")
        .add(2L, "Susan", "Morrison")
        .add(2L, "Bob", "Silver")
        .add(2L, "Joanna", "Silver")
        .add(3L, "Marci", "Barna")
        .add(3L, "Blake", "Burr")
        .add(3L, "Trudy", "Henderson")
        .add(3L, "Trudy", "Johnson")
        .add(4L, "Laci", "Zold")
        .add(5L, "Peti", "Rozsaszin").build();
    HiveIcebergTestUtils.validateData(expected,
        HiveIcebergTestUtils.valueForRow(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA, objects), 0);
  }

  @Test
  public void testMultiFiltersUpdate() throws Exception {
    Assume.assumeTrue(formatVersion >= 2);

    String[][] sql = new String[][]{
        {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Henderson' OR last_name='Johnson'"
        }, {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Taylor' AND customer_id=1"
        }};
    executeConcurrentlyNoRetry(sql);

    List<Object[]> objects =
        shell.executeStatement("SELECT * FROM customers ORDER BY customer_id, last_name, first_name");
    Assert.assertEquals(12, objects.size());
    List<Record> expected = TestHelper.RecordsBuilder.newInstance(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA)
        .add(1L, "Joanna", "Pierce")
        .add(1L, "Changed", "Taylor")
        .add(2L, "Jake", "Donnel")
        .add(2L, "Susan", "Morrison")
        .add(2L, "Bob", "Silver")
        .add(2L, "Joanna", "Silver")
        .add(3L, "Marci", "Barna")
        .add(3L, "Blake", "Burr")
        .add(3L, "Changed", "Henderson")
        .add(3L, "Changed", "Johnson")
        .add(4L, "Laci", "Zold")
        .add(5L, "Peti", "Rozsaszin")
        .build();
    HiveIcebergTestUtils.validateData(expected,
        HiveIcebergTestUtils.valueForRow(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA, objects), 0);
  }

  @Test
  public void testConflictingUpdateWithSubqueryReadingWholeTable() {
    // The subquery scan has no filter, so the conflict-detection filter covers the whole table and the change to
    // Donnel fails the update. Either serial order gives the same result here, since the change to Donnel doesn't
    // change max(customer_id), so this records that a scan of the whole table makes conflict detection stricter.
    String[][] sql = {
        {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Donnel'"
        }, {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Taylor' " +
                "AND customer_id < (SELECT max(customer_id) FROM customers)"
        }};

    Throwable ex = Assert.assertThrows(ValidationException.class, () -> executeConcurrentlyNoRetry(sql));
    Assert.assertTrue(ex.getMessage().startsWith("Found conflicting files"));

    assertOnlyDonnelChanged();
  }

  @Test
  public void testConflictingUpdateWithSubqueryPushingNothing() {
    // A virtual column under OR keeps the subquery scan from pushing a filter, so it reads every file.
    String[][] sql = {
        {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Donnel'"
        }, {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Taylor' " +
                "AND customer_id <= (SELECT max(customer_id) FROM customers " +
                "WHERE customer_id = 1 OR file__path IS NOT NULL)"
        }};

    Throwable ex = Assert.assertThrows(ValidationException.class, () -> executeConcurrentlyNoRetry(sql));
    Assert.assertTrue(ex.getMessage().startsWith("Found conflicting files"));

    assertOnlyDonnelChanged();
  }

  private void assertOnlyDonnelChanged() {
    List<Object[]> objects = shell.executeStatement(
        "SELECT last_name, first_name FROM customers WHERE last_name IN ('Donnel', 'Taylor') ORDER BY last_name");
    Assert.assertEquals(2, objects.size());
    Assert.assertArrayEquals(new Object[]{"Donnel", "Changed"}, objects.get(0));
    Assert.assertArrayEquals(new Object[]{"Taylor", "Sharon"}, objects.get(1));
  }

  @Test
  public void testUpdatesWithVirtualColumnUnderOr() throws Exception {
    Assume.assumeTrue(formatVersion >= 2);

    // Iceberg prunes with the filter widened to last_name='Taylor' OR customer_id=5, which no file of Donnel
    // matches, so the updates don't conflict.
    String[][] sql = {
        {
            "UPDATE customers SET first_name='Changed' WHERE last_name='Donnel'"
        }, {
            "UPDATE customers SET first_name='Changed' " +
                "WHERE (last_name='Taylor' AND partition__spec__id = 0) OR customer_id = 5"
        }};
    executeConcurrentlyNoRetry(sql);

    List<Object[]> objects = shell.executeStatement(
        "SELECT last_name, first_name FROM customers WHERE first_name = 'Changed' ORDER BY last_name");
    Assert.assertEquals(3, objects.size());
    Assert.assertEquals("Donnel", objects.get(0)[0]);
    Assert.assertEquals("Rozsaszin", objects.get(1)[0]);
    Assert.assertEquals("Taylor", objects.get(2)[0]);
  }

  /**
   * The DELETE's target scan pushes no filter, and its subquery reads the table with a filter on another partition.
   * A concurrent UPDATE, which commits first, rewrites Bob's row, which the DELETE also deletes. Either the DELETE
   * fails, or Bob is gone, as in either serial order.
   */
  @Test
  public void testConflictingDeleteWithUnfilteredTargetScan() throws Exception {
    Assume.assumeTrue(formatVersion >= 2);

    String[][] sql = {
        {
            "UPDATE customers SET first_name = 'Bob' WHERE first_name = 'Bob'"
        }, {
            DELETE_WITH_UNFILTERED_TARGET_SCAN
        }};
    boolean conflict = false;
    try {
      executeConcurrentlyNoRetry(sql);
    } catch (ValidationException e) {
      conflict = true;
    }
    List<Object[]> bob = shell.executeStatement("SELECT * FROM customers WHERE first_name = 'Bob'");
    Assert.assertTrue("The DELETE committed without a conflict, but Bob's row is still there",
        conflict || bob.isEmpty());
  }

  /**
   * Two concurrent self-MERGEs insert the same new row into a partition their source scan doesn't read. Either the
   * second fails, or the row is there once, as in either serial order.
   */
  @Test
  public void testConflictingSelfMergeInserts() throws Exception {
    String[][] sql = {{SELF_MERGE_INSERT}};
    boolean conflict = false;
    try {
      executeConcurrentlyNoRetry(sql);
    } catch (ValidationException e) {
      conflict = true;
    }
    List<Object[]> inserted = shell.executeStatement("SELECT * FROM customers WHERE customer_id = 101");
    Assert.assertTrue("Both MERGEs committed, and the row they insert is there " + inserted.size() + " times",
        conflict || inserted.size() == 1);
  }

  @Test
  public void testDeleteFilters() throws Exception {
    String[][] sql = new String[][] {
        {
            "DELETE FROM customers WHERE  last_name='Taylor'"
        }, {
            "DELETE FROM customers WHERE last_name='Donnel'"
        }, {
            "DELETE FROM customers WHERE last_name='Henderson' OR last_name='Johnson'"
        }};
    executeConcurrentlyNoRetry(sql);

    List<Object[]> objects =
        shell.executeStatement("SELECT * FROM customers ORDER BY customer_id, last_name, first_name");
    Assert.assertEquals(8, objects.size());
    List<Record> expected = TestHelper.RecordsBuilder.newInstance(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA)
        .add(1L, "Joanna", "Pierce")
        .add(2L, "Susan", "Morrison")
        .add(2L, "Bob", "Silver")
        .add(2L, "Joanna", "Silver")
        .add(3L, "Marci", "Barna")
        .add(3L, "Blake", "Burr")
        .add(4L, "Laci", "Zold")
        .add(5L, "Peti", "Rozsaszin")
        .build();
    HiveIcebergTestUtils.validateData(expected,
        HiveIcebergTestUtils.valueForRow(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA, objects), 0);
  }

  @Test
  public void testConflictingDeletes() throws Exception {
    String[][] sql = new String[][]{
        {
            "DELETE FROM customers WHERE customer_id=3 or first_name='Joanna'"
        }, {
            "DELETE FROM customers WHERE last_name='Johnson'"
        }};

    try {
      executeConcurrentlyNoRetry(sql);
    } catch (ValidationException ex) {
      if (formatVersion == 2) {
        Assert.fail("Unexpected ValidationException for format version 2");
      }
      Assert.assertTrue(ex.getMessage().startsWith(
          formatVersion == 3 ? "Found concurrently added DV" : "Found conflicting files"));
    }

    List<Object[]> objects =
        shell.executeStatement("SELECT * FROM customers ORDER BY customer_id, last_name, first_name");
    Assert.assertEquals(6, objects.size());
    List<Record> expected = TestHelper.RecordsBuilder.newInstance(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA)
        .add(1L, "Sharon", "Taylor")
        .add(2L, "Jake", "Donnel")
        .add(2L, "Susan", "Morrison")
        .add(2L, "Bob", "Silver")
        .add(4L, "Laci", "Zold")
        .add(5L, "Peti", "Rozsaszin")
        .build();
    HiveIcebergTestUtils.validateData(expected,
        HiveIcebergTestUtils.valueForRow(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA, objects), 0);
  }

  @Test
  public void testConflictingUpdates() {
    String[][] sql = new String[][] {{
            "UPDATE customers SET first_name='Changed' WHERE last_name='Taylor'"
        }};

    Throwable ex = Assert.assertThrows(ValidationException.class, () -> executeConcurrentlyNoRetry(sql));
    Assert.assertTrue(ex.getMessage().startsWith("Found conflicting files"));

    List<Object[]> objects =
        shell.executeStatement("SELECT * FROM customers ORDER BY customer_id, last_name, first_name");
    Assert.assertEquals(12, objects.size());
    List<Record> expected = TestHelper.RecordsBuilder.newInstance(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA)
        .add(1L, "Joanna", "Pierce")
        .add(1L, "Changed", "Taylor")
        .add(2L, "Jake", "Donnel")
        .add(2L, "Susan", "Morrison")
        .add(2L, "Bob", "Silver")
        .add(2L, "Joanna", "Silver")
        .add(3L, "Marci", "Barna")
        .add(3L, "Blake", "Burr")
        .add(3L, "Trudy", "Henderson")
        .add(3L, "Trudy", "Johnson")
        .add(4L, "Laci", "Zold")
        .add(5L, "Peti", "Rozsaszin")
        .build();
    HiveIcebergTestUtils.validateData(expected,
        HiveIcebergTestUtils.valueForRow(HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA, objects), 0);
  }

  @Test
  public void testConflictingUpdateAndDelete() {
    Assume.assumeTrue(formatVersion >= 2);

    String[][] sql = new String[][]{
        {
            "DELETE FROM customers WHERE customer_id=3 or first_name='Joanna'"
        }, {
            "UPDATE customers SET last_name='Changed' WHERE customer_id=3 or first_name='Joanna'"
        }};

    Throwable ex = Assert.assertThrows(ValidationException.class, () -> executeConcurrentlyNoRetry(sql));
    Assert.assertTrue(ex.getMessage().startsWith("Found new conflicting delete files"));

    List<Object[]> res = shell.executeStatement("SELECT count(*) FROM customers " +
        "WHERE customer_id != 3 and first_name != 'Joanna'");
    Assert.assertEquals(6L, res.getFirst()[0]);
  }

  @Test
  public void testConflictingMergeInserts() {
    testTables.createTable(shell, "source", HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA,
        PartitionSpec.unpartitioned(), fileFormat, HiveIcebergStorageHandlerTestUtils.OTHER_CUSTOMER_RECORDS_1);

    testTables.createTable(shell, "target", HiveIcebergStorageHandlerTestUtils.CUSTOMER_SCHEMA,
        PartitionSpec.unpartitioned(), fileFormat, HiveIcebergStorageHandlerTestUtils.CUSTOMER_RECORDS,
        formatVersion, Collections.emptyMap(), STORAGE_HANDLER_STUB);

    String[][] sql = {{
            "MERGE INTO target t USING source src ON t.customer_id = src.customer_id " +
                "WHEN NOT MATCHED THEN " +
                "INSERT values (src.customer_id, src.first_name, src.last_name)"
        }};

    Throwable ex = Assert.assertThrows(ValidationException.class, () -> executeConcurrentlyNoRetry(sql));
    Assert.assertTrue(ex.getMessage().startsWith("Found conflicting files"));

    List<Object[]> res = shell.executeStatement("SELECT count(*) FROM target");
    Assert.assertEquals(6L, res.getFirst()[0]);
  }

  @Test
  public void testConcurrentInsertAndOverwrite() throws Exception {
    Assume.assumeTrue(formatVersion >= 2);

    Schema schema = new Schema(
        required(1, "i", Types.IntegerType.get()),
        required(2, "p", Types.IntegerType.get())
    );
    PartitionSpec spec = PartitionSpec.builderFor(schema).truncate("i", 10).build();

    // create and insert an initial batch of records
    testTables.createTable(shell, "ice_t", schema, spec, fileFormat,
        TestHelper.RecordsBuilder.newInstance(schema)
          .add(1, 1)
          .add(2, 2)
          .add(10, 10)
          .add(20, 20)
          .add(40, 40)
          .add(30, 30)
          .build(),
        formatVersion, Collections.emptyMap(), STORAGE_HANDLER_STUB);

    String[][] sql = new String[][] {
        {
            "INSERT INTO ice_t SELECT i*100, p*100 FROM ice_t"
        }, {
            "INSERT OVERWRITE TABLE ice_t SELECT i+1, p+1 FROM ice_t"
        }};
    executeConcurrentlyWithExtLocking(sql);

    List<Object[]> objects =
        shell.executeStatement("SELECT * FROM ice_t");
    Assert.assertEquals(12, objects.size());
    List<Record> expected = TestHelper.RecordsBuilder.newInstance(schema)
        .add(2, 2)
        .add(3, 3)
        .add(11, 11)
        .add(21, 21)
        .add(31, 31)
        .add(41, 41)
        .add(101, 101)
        .add(201, 201)
        .add(1001, 1001)
        .add(2001, 2001)
        .add(3001, 3001)
        .add(4001, 4001)
        .build();
    HiveIcebergTestUtils.validateData(expected,
        HiveIcebergTestUtils.valueForRow(schema, objects), 0);
  }
}
