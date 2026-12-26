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
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.ReplChangeManager;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.FileNotFoundException;

import static org.apache.hadoop.hive.common.repl.ReplConst.SOURCE_OF_REPLICATION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deferred-cleanup entries (enqueued e.g. on DROP TABLE of a transactional table) carry an explicit
 * location which the Cleaner removes through {@link FSRemover}. When the database is a source of
 * replication, FSRemover first recycles the location into the ChangeManager root and only then
 * deletes it.
 *
 * If the location has already been removed, the cleanup request should be considered done:
 * there is nothing left to recycle or to delete. {@link ReplChangeManager#recycle} however fails on
 * a missing path, so the entry must not be left in the queue to be retried forever.
 */
public class TestCleanerMissingLocationWithReplication extends TestCleaner {

  private static final String DB_NAME = "cleaner_repl_source_db";
  private static final Path CM_ROOT = new Path(System.getProperty("test.tmp.dir"),
      "cmroot_" + TestCleanerMissingLocationWithReplication.class.getSimpleName());

  private FileSystem fs;

  @BeforeEach
  @Override
  public void setup() throws Exception {
    HiveConf conf = new HiveConf();
    fs = FileSystem.get(conf);
    conf.setBoolVar(HiveConf.ConfVars.REPL_CM_ENABLED, true);
    conf.setVar(HiveConf.ConfVars.REPL_CM_DIR, CM_ROOT.toString());
    setup(conf);
    fs.mkdirs(CM_ROOT);

    Database db = new Database();
    db.setName(DB_NAME);
    db.putToParameters(SOURCE_OF_REPLICATION, "1,2,3");
    ms.createDatabase(db);
  }

  @AfterEach
  public void tearDown() throws Exception {
    ms.dropDatabase(DB_NAME, true, true, true);
    fs.delete(CM_ROOT, true);
    compactorTestCleanup();
  }

  /**
   * The location exists, its files are recycled into the CM root, the location is removed
   * and the compaction queue entry is gone.
   */
  @Test
  public void testDeferredCleanupForExistingLocationIsRecycledAndCleaned() throws Exception {
    String tableName = "existing_location";
    Table t = newTable(DB_NAME, tableName, false);
    addBaseFile(t, null, 20L, 20);

    Path location = new Path(t.getSd().getLocation());
    assertTrue(fs.exists(location), "The table location must exist before the Cleaner runs");

    enqueueDeferredCleanup(t, t.getSd().getLocation(), true, 20L);
    startCleaner();

    assertFalse(fs.exists(location), "Cleaner should have removed the table location");
    assertTrue(fs.listStatus(CM_ROOT).length > 0,
        "Files of the removed location should have been recycled into the CM root");
    assertEquals(0, countReadyForCleaning(DB_NAME, tableName),
        "The deferred-cleanup entry should have been removed from the queue");
  }

  /**
   * The location has already been removed before the Cleaner runs. With CM enabled on a replication
   * source database the entry must still be treated as cleaned, rather than failing in
   * {@link ReplChangeManager#recycle} and staying in the queue.
   */
  @Test
  public void testDeferredCleanupForMissingLocationIsCleaned() throws Exception {
    String tableName = "missing_location";
    Table t = newTable(DB_NAME, tableName, false);
    addBaseFile(t, null, 20L, 20);

    Path location = new Path(t.getSd().getLocation());
    enqueueDeferredCleanup(t, t.getSd().getLocation(), true, 20L);

    fs.delete(location, true);
    assertFalse(fs.exists(location), "The table location must be gone before the Cleaner runs");
    assertThrows(FileNotFoundException.class,
        () -> ReplChangeManager.getInstance(conf).recycle(location, ReplChangeManager.RecycleType.MOVE, true));
    assertEquals(1, countReadyForCleaning(DB_NAME, tableName), "Exactly one deferred-cleanup entry should be queued");

    for (int cycle = 1; cycle <= 3; cycle++) {
      startCleaner();
      assertEquals(0, countReadyForCleaning(DB_NAME, tableName), "After cleaner cycle " + cycle +
          " a location that no longer exists must not keep its entry in the compaction queue");
    }
  }

}
