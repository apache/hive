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

package org.apache.hive;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.DriverFactory;
import org.apache.hadoop.hive.ql.IDriver;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.HiveMetaStoreClientWithLocalCache;
import org.apache.hadoop.hive.ql.metadata.events.MetadataCacheEventConsumer;
import org.apache.hadoop.hive.ql.metadata.events.NotificationEventPoll;
import org.apache.hadoop.hive.ql.processors.CommandProcessorException;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The HS2 metadata cache by notification events (HIVE-30264) with Iceberg tables in a REST catalog that no
 * metastore is behind, as Polaris is. Their commits produce no notification event, so nothing of theirs may be
 * cached across queries without asking the catalog: each query loads the table from the catalog, once. A table
 * that did not change since the last load is answered 304, with no metadata.
 * <p>
 * The queries are compiled the way HS2 compiles them, with the event poll and the HS2-level cache HS2 starts, and
 * the session opted in to the cache.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class MetadataCacheWithRESTCatalogTestBase {
  static final String DB_NAME = "default";

  // static: an instance field is not set yet when the per-class setup runs
  @TempDir
  static Path dir;
  InMemoryRESTCatalogServer catalog;
  HiveConf conf;
  // a table of its own for each test, so that the catalog and the metastore are set up once
  private int tableCount;
  String tableName;

  /** The configuration of HS2 and of its session, with the cache on. */
  abstract HiveConf hiveConf(String restCatalogUri, Path dir);

  /** The table properties of the Hive table, as in CREATE TABLE ... TBLPROPERTIES (...). */
  abstract String tableProperties();

  @BeforeAll
  void beforeAll() throws Exception {
    catalog = new InMemoryRESTCatalogServer(dir.resolve("warehouse"));
    try (RESTCatalog otherEngine = catalog.newClient(new Configuration())) {
      // with the location Hive needs of a database it creates tables in
      // a mutable map: the request builder looks up null keys
      otherEngine.createNamespace(Namespace.of(DB_NAME),
          new HashMap<>(Map.of("location", dir.resolve("warehouse").resolve(DB_NAME + ".db").toUri().toString())));
    }

    conf = hiveConf(catalog.uri(), dir);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_SUPPORT_CONCURRENCY, false);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_STATS_AUTOGATHER, false);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_SERVER2_ENABLE_DOAS, false);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_CLI_TEZ_INITIALIZE_SESSION, false);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_QUERY_HISTORY_ENABLED, false);
    conf.setVar(HiveConf.ConfVars.SCRATCH_DIR, dir.resolve("scratch").toString());
    conf.setVar(HiveConf.ConfVars.LOCAL_SCRATCH_DIR, dir.resolve("local_scratch").toString());
    // as HiveServer2 sets up the HS2-level cache and the event poll at startup
    conf.setBoolVar(HiveConf.ConfVars.MSC_CACHE_ENABLED, true);
    conf.setVar(HiveConf.ConfVars.HIVE_NOTFICATION_EVENT_CONSUMERS, MetadataCacheEventConsumer.class.getName());
    conf.setVar(HiveConf.ConfVars.HIVE_NOTFICATION_EVENT_POLL_INTERVAL, "1s");
    conf.setBoolVar(HiveConf.ConfVars.HIVE_METADATA_CACHE_NONTRANSACTIONAL_ENABLED, true);

    SessionState.start(new SessionState(conf));
    HiveMetaStoreClientWithLocalCache.init(conf);
    NotificationEventPoll.initialize(conf);
  }

  @BeforeEach
  void before() throws Exception {
    tableName = "t" + tableCount++;
    run("create table " + tableName + " (a int) stored by iceberg tblproperties (" + tableProperties() + ")");
  }

  @AfterAll
  void afterAll() throws Exception {
    NotificationEventPoll.shutdown();
    if (SessionState.get() != null) {
      SessionState.get().close();
    }
    Hive.closeCurrent();
    if (catalog != null) {
      catalog.close();
    }
  }

  @Test
  void testOneCatalogLoadPerQuery() throws Exception {
    catalog.resetCounts();
    compile("select a from " + tableName);
    assertEquals(1, catalog.loadTableCount(DB_NAME, tableName), "loads of the first query");

    // nothing is cached across queries without asking the catalog: the table may have changed
    compile("select a from " + tableName);
    assertEquals(2, catalog.loadTableCount(DB_NAME, tableName), "loads of both queries");
  }

  @Test
  void testUnchangedTableIsNotSentAgain() throws Exception {
    compile("select a from " + tableName);
    catalog.resetCounts();

    compile("select a from " + tableName);
    assertEquals(1, catalog.loadTableCount(DB_NAME, tableName), "loads of the next query");
    assertEquals(0, catalog.configCount(), "catalogs built");
    // the session kept its catalog, which has the table as it was loaded
    assertEquals(1, catalog.notModifiedCount(DB_NAME, tableName), "loads answered with no metadata");
  }

  @Test
  void testCommitFromAnotherEngineSeenByTheNextQuery() throws Exception {
    compile("select a from " + tableName);

    try (RESTCatalog otherEngine = catalog.newClient(new Configuration())) {
      otherEngine.loadTable(TableIdentifier.of(DB_NAME, tableName)).updateSchema()
          .addColumn("b", Types.IntegerType.get()).commit();
    }

    catalog.resetCounts();
    // fails to compile if the query got the table as it was before the commit
    assertEquals(List.of("b"), compile("select b from " + tableName));
    assertEquals(0, catalog.notModifiedCount(DB_NAME, tableName), "loads answered with no metadata");
  }

  void run(String sql) throws CommandProcessorException {
    IDriver driver = DriverFactory.newDriver(conf);
    try {
      driver.run(sql);
    } finally {
      driver.close();
    }
  }

  /**
   * Compiles the query as a new query, as HS2 does before it runs one.
   * @return the names of the columns of its result
   */
  List<String> compile(String sql) throws CommandProcessorException {
    IDriver driver = DriverFactory.newDriver(conf);
    try {
      driver.compileAndRespond(sql);
      // table.column
      return driver.getSchema().getFieldSchemas().stream()
          .map(column -> column.getName().substring(column.getName().lastIndexOf('.') + 1))
          .toList();
    } finally {
      driver.close();
    }
  }
}
