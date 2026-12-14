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
package org.apache.hadoop.hive.ql.txn.compactor;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Covers the deferred-cleanup path, when a transactional table is dropped without
 * deleting its data: it enqueues a compaction entry carrying an explicit location
 * property so the Cleaner can purge the directory without needing to resolve a
 * table that no longer exists.
 *
 * When the directory named by the location parameter is already deleted, the
 * Cleaner still tries to delete the directory, but it fails, so puts back
 * the compaction entry to the queue. This can result compaction entries
 * circulating in the queue forever.
 */
public class TestCleanupRequestForMissingLocation extends TestCleaner {

  private static final String DB_NAME = "default";
  /**
   * A deferred-cleanup entry whose location directory still exists is
   * cleaned in one cycle: the directory is removed and the queue entry leaves
   * the ready-for-cleaning state.
   */
  @Test
  public void testCleanupRequestForExistingLocationIsCleaned() throws Exception {
    String tableName = "deferred_cleanup_location_present";
    Table t = newTable(DB_NAME, tableName, false);

    addBaseFile(t, null, 20L, 20);
    burnThroughTransactions(t.getCatName(), DB_NAME, tableName, 25);

    String location = t.getSd().getLocation();
    FileSystem fs = FileSystem.get(conf);
    assertTrue(fs.exists(new Path(location)), "The table location must exist on disk");

    enqueueDeferredCleanup(t, location, false, 25L);
    startCleaner();

    assertFalse(fs.exists(new Path(location)),
        "Cleaner should have removed the table directory named by the location property");
    assertEquals(0, countReadyForCleaning(DB_NAME, tableName),
        "Queue entry should have left CQ_STATE='r' after a successful cleanup");
  }

  /**
   * A deferred-cleanup entry whose location directory has already been
   * removed must still be marked cleaned and leave the queue, rather than
   * being retried forever.
   */
  @Test
  public void testCleanupRequestForMissingLocationIsCleaned() throws Exception {
    String tableName = "deferred_cleanup_location_missing";
    Table t = newTable(DB_NAME, tableName, false);

    addBaseFile(t, null, 20L, 20);
    burnThroughTransactions(t.getCatName(), DB_NAME, tableName, 25);

    String location = t.getSd().getLocation();
    enqueueDeferredCleanup(t, location, false, 25L);

    FileSystem fs = FileSystem.get(conf);
    fs.delete(new Path(location), true);
    assertFalse(fs.exists(new Path(location)),
        "The table location must be gone before the Cleaner runs");

    assertEquals(1, countReadyForCleaning(DB_NAME, tableName),
        "Exactly one ready-for-cleaning entry for this table");
    startCleaner();
    assertEquals(0, countReadyForCleaning(DB_NAME, tableName),
        "A location that no longer exists means there is nothing left to clean, so the entry "
            + "must be marked cleaned and leave CQ_STATE='r'.");

  }

  /**
   * Same as {@link #testCleanupRequestForMissingLocationIsCleaned()} but runs
   * several Cleaner cycles, asserting the entry does not reappear.
   */
  @Test
  public void testCleanupRequestForMissingLocationDoesNotReappear() throws Exception {
    String tableName = "deferred_cleanup_missing_no_reappear";
    Table t = newTable(DB_NAME, tableName, false);

    addBaseFile(t, null, 20L, 20);
    burnThroughTransactions(t.getCatName(), DB_NAME, tableName, 25);

    String location = t.getSd().getLocation();
    enqueueDeferredCleanup(t, location, false, 25L);

    FileSystem fs = FileSystem.get(conf);
    fs.delete(new Path(location), true);

    for (int cycle = 1; cycle <= 3; cycle++) {
      startCleaner();
      assertEquals(0, countReadyForCleaning(DB_NAME, tableName),
          "After cycle " + cycle + " no ready-for-cleaning entry should remain for this table");
    }
  }

}