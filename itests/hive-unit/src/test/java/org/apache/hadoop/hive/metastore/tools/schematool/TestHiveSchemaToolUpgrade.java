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
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.collections4.SetUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.ObjectStore;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.SQLPrimaryKey;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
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

    // hive-site.xml in itests enables autoCreateAll and disables schema verification;
    // enforce SchemaTool ownership of all DDL.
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

          tables.put(dbName + "." + tableName, TableDef.from(table, primaryKeys));
        }
      }
      return new MetastoreSchema(databases, Collections.unmodifiableMap(tables));
    }
  }

  private static void assertMetastoreSchemaEquals(
      MetastoreSchema expected, MetastoreSchema actual, String targetVersion) {
    Set<String> missingDbs = SetUtils.difference(expected.databases(), actual.databases());
    Set<String> extraDbs = SetUtils.difference(actual.databases(), expected.databases());
    Assert.assertTrue(
        String.format("Metastore databases differ from fresh %s; missing=%s, unexpected=%s",
            targetVersion, missingDbs, extraDbs),
        missingDbs.isEmpty() && extraDbs.isEmpty());

    Set<String> missingTables =
        SetUtils.difference(expected.tables().keySet(), actual.tables().keySet());
    Set<String> extraTables =
        SetUtils.difference(actual.tables().keySet(), expected.tables().keySet());
    Assert.assertTrue(
        String.format("Metastore objects differ from fresh %s; missing=%s, unexpected=%s",
            targetVersion, missingTables, extraTables),
        missingTables.isEmpty() && extraTables.isEmpty());

    expected.tables().forEach((objectName, expectedDef) -> Assert.assertEquals(
        "Definition mismatch for " + objectName, expectedDef, actual.tables().get(objectName)));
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

  // Preserves column and partition-key order from Thrift FieldSchema.
  private record ColumnDef(String name, String type, String comment) {

    static List<ColumnDef> fromList(List<FieldSchema> fields) {
      if (fields == null) {
        return List.of();
      }
      return fields.stream()
          .map(fs -> new ColumnDef(fs.getName(), fs.getType(), fs.getComment()))
          .toList();
    }
  }

  // Primary-key column constraint from Thrift SQLPrimaryKey, sorted by keySeq and columnName.
  private record PrimaryKeyDef(
      String columnName,
      int keySeq,
      String pkName,
      boolean enable,
      boolean validate,
      boolean rely) {

    static List<PrimaryKeyDef> fromList(List<SQLPrimaryKey> keys) {
      if (keys == null || keys.isEmpty()) {
        return List.of();
      }
      return keys.stream()
          .map(pk -> new PrimaryKeyDef(
              pk.getColumn_name(),
              pk.getKey_seq(),
              pk.getPk_name(),
              pk.isEnable_cstr(),
              pk.isValidate_cstr(),
              pk.isRely_cstr()))
          .sorted(Comparator.comparingInt(PrimaryKeyDef::keySeq)
              .thenComparing(PrimaryKeyDef::columnName, Comparator.nullsFirst(String::compareTo)))
          .toList();
    }
  }

  // Leaves out createTime, lastAccessTime, owner, and sd.getLocation()
  // so assertEquals checks schema only.
  private record TableDef(
      String tableType,
      List<ColumnDef> cols,
      List<ColumnDef> partitionKeys,
      List<PrimaryKeyDef> primaryKeys,
      String inputFormat,
      String outputFormat,
      String serdeLib,
      Map<String, String> serdeParams,
      Map<String, String> tableParams,
      String viewOriginalText,
      String viewExpandedText) {

    static TableDef from(Table table, List<SQLPrimaryKey> primaryKeys) {
      StorageDescriptor sd = table.getSd();
      SerDeInfo serde = sd != null ? sd.getSerdeInfo() : null;
      return new TableDef(
          table.getTableType(),
          ColumnDef.fromList(sd != null ? sd.getCols() : null),
          ColumnDef.fromList(table.getPartitionKeys()),
          PrimaryKeyDef.fromList(primaryKeys),
          sd != null ? sd.getInputFormat() : null,
          sd != null ? sd.getOutputFormat() : null,
          serde != null ? serde.getSerializationLib() : null,
          sortedCopy(serde != null ? serde.getParameters() : null, false),
          sortedCopy(table.getParameters(), true),
          // Compare original and expanded view SQL, ignoring script whitespace formatting diffs.
          StringUtils.normalizeSpace(table.getViewOriginalText()),
          StringUtils.normalizeSpace(table.getViewExpandedText()));
    }

    private static Map<String, String> sortedCopy(
        Map<String, String> source, boolean normalizeTableParams) {
      Map<String, String> sorted = new TreeMap<>();
      MapUtils.emptyIfNull(source).forEach((key, value) -> {
        if (normalizeTableParams && hive_metastoreConstants.DDL_TIME.equals(key)) {
          return;
        }
        String normalizedValue = normalizeTableParams && HIVE_SQL_QUERY_PARAM.equals(key)
            ? StringUtils.normalizeSpace(value)
            : value;
        sorted.put(key, normalizedValue);
      });
      return Collections.unmodifiableMap(sorted);
    }
  }
}
