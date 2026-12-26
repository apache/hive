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

package org.apache.hadoop.hive.metastore.tools.schematool;

import java.io.File;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.commons.cli.Option;
import org.apache.commons.cli.OptionGroup;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.collections4.SetUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.ObjectStore;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.SQLPrimaryKey;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hive.beeline.schematool.HiveSchemaTool;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * End-to-end regression tests for Hive SYSDB schema upgrades executed via {@link HiveSchemaTool}.
 * Compares upgraded metastore schemas across all databases against a clean {@link HiveSchemaTool}
 * initialization of the current schema version, using isolated Derby metastores initialized by
 * {@link MetastoreSchemaTool}.
 */
public class TestHiveSchemaToolUpgrade {

  // ---------------------------------------------------------------------------
  // Constants & JUnit Lifecycle
  // ---------------------------------------------------------------------------

  // Maven (itests/hive-unit setup-metastore-scripts) copies SQL scripts into ${test.tmp.dir}.
  private static final String METASTORE_HOME = System.getProperty("test.tmp.dir", "target/tmp");
  private static final String HIVE_SQL_QUERY_PARAM = "hive.sql.query";

  @Rule
  public final TemporaryFolder tempDir = TemporaryFolder.builder().assureDeletion().build();

  private final Map<String, String> savedProperties = new HashMap<>();
  private final List<String> derbyUrls = new ArrayList<>();

  @Before
  public void setUp() throws Exception {
    resetStaticMetastoreState();
    File protoBaseDir = tempDir.newFolder("proto_events");

    // hive-site.xml in itests enables autoCreateAll and disables schema verification,
    // so enforce SchemaTool ownership of all DDL.
    setTrackedProperty(MetastoreConf.ConfVars.AUTO_CREATE_ALL.getHiveName(), "false");
    setTrackedProperty(MetastoreConf.ConfVars.SCHEMA_VERIFICATION.getHiveName(), "true");
    setTrackedProperty(
        HiveConf.ConfVars.HIVE_PROTO_EVENTS_BASE_PATH.varname, protoBaseDir.getAbsolutePath());
  }

  @After
  public void tearDown() {
    try {
      savedProperties.forEach((key, value) -> {
        if (value == null) {
          System.clearProperty(key);
        } else {
          System.setProperty(key, value);
        }
      });
      resetStaticMetastoreState();
    } finally {
      shutdownDerbyDatabases();
    }
  }

  // ---------------------------------------------------------------------------
  // Unit Tests
  // ---------------------------------------------------------------------------

  /**
   * Regression test for HIVE-30285: upgrading Hive SYSDB from 4.2.0 to the current schema
   * version via {@code -upgradeSchema} must match a fresh installation.
   */
  @Test
  public void testUpgrade420ToCurrentOnHiveDbType() throws Exception {
    verifyUpgrade("4.2.0");
  }

  /**
   * Regression test for HIVE-30285: upgrading Hive SYSDB from 4.1.0 through the
   * current schema version via {@code -upgradeSchema} must match a fresh installation and avoid
   * leaking objects into default or new databases.
   */
  @Test
  public void testUpgrade410ToCurrentOnHiveDbType() throws Exception {
    verifyUpgrade("4.1.0");
  }

  /**
   * Verifies multi-hop Hive SYSDB upgrade chaining from 4.0.0 through the current schema version
   * via {@code -upgradeSchema} matches a fresh installation.
   */
  @Test
  public void testUpgrade400ToCurrentOnHiveDbType() throws Exception {
    verifyUpgrade("4.0.0");
  }

  // ---------------------------------------------------------------------------
  // Upgrade Runner
  // ---------------------------------------------------------------------------

  /**
   * Upgrades an isolated Derby-backed metastore from {@code fromVersion} to the current Hive schema
   * version using {@code schematool -upgradeSchema} and asserts that:
   * <ol>
   *   <li>{@code SYS.VERSION} matches and is compatible with the current schema version.</li>
   *   <li>All databases, tables, views, and primary keys match a fresh install.</li>
   * </ol>
   */
  private void verifyUpgrade(String fromVersion) throws Exception {
    HiveConf freshConf = newIsolatedDerbyConf("fresh_latest");
    initDerbyMetastore(freshConf);
    MetastoreSchemaTool freshTool = initHiveSysDb(freshConf);
    String targetVersion = freshTool.getMetaStoreSchemaInfo().getHiveSchemaVersion();
    Assert.assertEquals(targetVersion, readSchemaVersion(freshTool));
    MetastoreSchema expectedSchema = readMetastoreSchema(freshConf);

    HiveConf upgradeConf = newIsolatedDerbyConf("upgrade_" + fromVersion);
    initDerbyMetastore(upgradeConf);
    MetastoreSchemaTool fromVersionTool = initHiveSysDb(upgradeConf, fromVersion);
    Assert.assertEquals(fromVersion, readSchemaVersion(fromVersionTool));

    MetastoreSchemaTool upgradedTool = upgradeHiveSysDb(upgradeConf);
    String upgradedVersion = readSchemaVersion(upgradedTool);
    Assert.assertEquals(
        "SYS.VERSION mismatch after upgrading from " + fromVersion,
        targetVersion, upgradedVersion);
    upgradedTool.assertCompatibleVersion(targetVersion, upgradedVersion);

    MetastoreSchema actualSchema = readMetastoreSchema(upgradeConf);
    assertMetastoreSchemaEquals(expectedSchema, actualSchema, targetVersion);
  }

  private static String readSchemaVersion(MetastoreSchemaTool tool) throws Exception {
    return tool.getMetaStoreSchemaInfo().getMetaStoreSchemaVersion(tool.getConnectionInfo(false));
  }

  // ---------------------------------------------------------------------------
  // Schema Reader & Assertions
  // ---------------------------------------------------------------------------

  private static MetastoreSchema readMetastoreSchema(HiveConf dbConf) throws Exception {
    String defaultCatalog = MetaStoreUtils.getDefaultCatalog(dbConf);
    try (IMetaStoreClient client = new HiveMetaStoreClient(dbConf)) {
      // Includes default, sys, and information_schema (catches objects leaked into default).
      Set<String> databases = Collections.unmodifiableSet(new TreeSet<>(client.getAllDatabases()));
      Map<String, TableDef> tables = new TreeMap<>();
      for (String dbName : databases) {
        for (String tableName : client.getAllTables(dbName)) {
          GetTableRequest tableRequest = new GetTableRequest(dbName, tableName);
          tableRequest.setCatName(defaultCatalog);
          Table table = client.getTable(tableRequest);

          PrimaryKeysRequest pkRequest = new PrimaryKeysRequest(dbName, tableName);
          pkRequest.setCatName(defaultCatalog);
          List<SQLPrimaryKey> primaryKeys = client.getPrimaryKeys(pkRequest);

          tables.put(dbName + "." + tableName, new TableDef(table, primaryKeys));
        }
      }
      return new MetastoreSchema(databases, Collections.unmodifiableMap(tables));
    }
  }

  private static void assertMetastoreSchemaEquals(
      MetastoreSchema expected, MetastoreSchema actual, String targetVersion) {
    assertSetEquals("Metastore databases", targetVersion, expected.databases(), actual.databases());
    assertSetEquals(
        "Metastore objects", targetVersion, expected.tables().keySet(), actual.tables().keySet());
    expected.tables().forEach((objectName, expectedDef) -> Assert.assertEquals(
        "Definition mismatch for " + objectName, expectedDef, actual.tables().get(objectName)));
  }

  private static void assertSetEquals(
      String label, String targetVersion, Set<String> expected, Set<String> actual) {
    if (!SetUtils.isEqualSet(expected, actual)) {
      Assert.fail(String.format("%s differ from fresh %s; missing=%s, unexpected=%s",
          label, targetVersion, SetUtils.difference(expected, actual),
          SetUtils.difference(actual, expected)));
    }
  }

  // ---------------------------------------------------------------------------
  // Isolated Derby & SchemaTool Setup
  // ---------------------------------------------------------------------------

  private HiveConf newIsolatedDerbyConf(String dirPrefix) {
    resetStaticMetastoreState();
    // Do not pre-create derbyDbDir; Derby's create=true fails if the directory already exists.
    File derbyDbDir = new File(tempDir.getRoot(), dirPrefix + "_" + derbyUrls.size());
    String derbyUrl = "jdbc:derby:" + derbyDbDir.getAbsolutePath() + ";create=true";
    derbyUrls.add(derbyUrl);
    setTrackedProperty(MetastoreConf.ConfVars.CONNECT_URL_KEY.getHiveName(), derbyUrl);

    HiveConf isolatedConf = new HiveConf(TestHiveSchemaToolUpgrade.class);
    MetastoreConf.setVar(isolatedConf, MetastoreConf.ConfVars.CONNECT_URL_KEY, derbyUrl);
    return isolatedConf;
  }

  private void initDerbyMetastore(HiveConf dbConf) {
    // Derby uses the latest schema so HMS boots; initHiveSysDb controls the SYS version.
    MetastoreSchemaTool derbyTool = new MetastoreSchemaTool();
    String[] initArgs = {
        "-dbType", HiveSchemaHelper.DB_DERBY,
        "-initSchema"
    };
    Assert.assertEquals(0, derbyTool.run(METASTORE_HOME, initArgs, null, dbConf));
  }

  private MetastoreSchemaTool initHiveSysDb(HiveConf dbConf) {
    return initHiveSysDb(dbConf, null);
  }

  private MetastoreSchemaTool initHiveSysDb(HiveConf dbConf, String version) {
    List<String> args = new ArrayList<>(List.of(
        "-dbType", HiveSchemaHelper.DB_HIVE,
        "-metaDbType", HiveSchemaHelper.DB_DERBY));
    if (version == null) {
      args.add("-initSchema");
    } else {
      args.add("-initSchemaTo");
      args.add(version);
    }
    return runHiveSchemaTool(dbConf, args.toArray(new String[0]));
  }

  private MetastoreSchemaTool upgradeHiveSysDb(HiveConf dbConf) {
    return runHiveSchemaTool(dbConf, new String[] {
        "-dbType", HiveSchemaHelper.DB_HIVE,
        "-metaDbType", HiveSchemaHelper.DB_DERBY,
        "-upgradeSchema"
    });
  }

  private MetastoreSchemaTool runHiveSchemaTool(HiveConf dbConf, String[] args) {
    MetastoreSchemaTool hiveTool = new HiveSchemaTool();
    int exitCode = hiveTool.run(METASTORE_HOME, args, buildMetaDbTypeOptions(), dbConf);
    Assert.assertEquals(0, exitCode);
    return hiveTool;
  }

  private static OptionGroup buildMetaDbTypeOptions() {
    OptionGroup additionalGroup = new OptionGroup();
    Option metaDbTypeOpt = Option.builder("metaDbType")
        .argName("metaDatabaseType")
        .hasArgs()
        .desc("Used only if upgrading the system catalog for hive")
        .build();
    additionalGroup.addOption(metaDbTypeOpt);
    return additionalGroup;
  }

  private void setTrackedProperty(String key, String value) {
    if (!savedProperties.containsKey(key)) {
      savedProperties.put(key, System.getProperty(key));
    }
    System.setProperty(key, value);
  }

  private void shutdownDerbyDatabases() {
    for (String derbyUrl : derbyUrls) {
      String shutdownUrl = derbyUrl.replace(";create=true", ";shutdown=true");
      try {
        DriverManager.getConnection(shutdownUrl);
      } catch (SQLException expected) {
        // Derby always throws SQLState 08006 on successful DB shutdown; ignore if not booted.
      }
    }
    derbyUrls.clear();
  }

  private static void resetStaticMetastoreState() {
    Hive.closeCurrent();
    ObjectStore.setSchemaVerified(false);
  }

  // ---------------------------------------------------------------------------
  // Schema Definition Models
  // ---------------------------------------------------------------------------

  private record MetastoreSchema(Set<String> databases, Map<String, TableDef> tables) {
  }

  private record TableDef(Table table, List<SQLPrimaryKey> primaryKeys) {

    TableDef {
      table = normalizeTable(table);
      primaryKeys = sortPrimaryKeys(primaryKeys);
    }

    // Remove table id, create/access time, owner, location and whitespace in the DDL text
    private static Table normalizeTable(Table source) {
      Table table = source.deepCopy();
      table.unsetId();
      table.unsetOwner();
      // Required fields: unset() keeps the old value, so zero them instead
      table.setCreateTime(0);
      table.setLastAccessTime(0);
      if (table.isSetSd()) {
        table.getSd().unsetLocation();
      }
      if (table.isSetParameters()) {
        table.getParameters().remove(hive_metastoreConstants.DDL_TIME);
        table.getParameters().computeIfPresent(
            HIVE_SQL_QUERY_PARAM, (key, value) -> StringUtils.normalizeSpace(value));
      }
      // Compare original and expanded view SQL, ignoring script whitespace formatting diffs.
      table.setViewOriginalText(StringUtils.normalizeSpace(table.getViewOriginalText()));
      table.setViewExpandedText(StringUtils.normalizeSpace(table.getViewExpandedText()));
      return table;
    }

    private static List<SQLPrimaryKey> sortPrimaryKeys(List<SQLPrimaryKey> keys) {
      return ListUtils.emptyIfNull(keys).stream()
          .sorted(Comparator.comparingInt(SQLPrimaryKey::getKey_seq)
              .thenComparing(
                  SQLPrimaryKey::getColumn_name, Comparator.nullsFirst(String::compareTo)))
          .toList();
    }
  }
}
