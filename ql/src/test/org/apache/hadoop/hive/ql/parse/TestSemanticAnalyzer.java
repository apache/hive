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
package org.apache.hadoop.hive.ql.parse;


import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import com.google.common.collect.Sets;
import org.antlr.runtime.CommonToken;
import org.apache.hadoop.hive.common.MaterializationSnapshot;
import org.apache.hadoop.hive.common.type.Date;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConfForTest;
import org.apache.hadoop.hive.metastore.TableType;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.ddl.DDLSemanticAnalyzerFactory;
import org.apache.hadoop.hive.ql.ddl.table.create.CreateTableAnalyzer;
import org.apache.hadoop.hive.ql.QueryProperties;
import org.apache.hadoop.hive.ql.QueryProperties.QueryType;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.cache.results.QueryResultsCache;
import org.apache.hadoop.hive.ql.exec.ColumnInfo;
import org.apache.hadoop.hive.ql.exec.FileSinkOperator;
import org.apache.hadoop.hive.ql.exec.LateralViewJoinOperator;
import org.apache.hadoop.hive.ql.exec.Operator;
import org.apache.hadoop.hive.ql.exec.ReduceSinkOperator;
import org.apache.hadoop.hive.ql.exec.ScriptOperator;
import org.apache.hadoop.hive.ql.exec.TableScanOperator;
import org.apache.hadoop.hive.ql.exec.UDTFOperator;
import org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;
import org.apache.hadoop.hive.ql.lockmgr.HiveTxnManager;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.MaterializedViewMetadata;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.plan.ExprNodeColumnDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeConstantDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeDescUtils;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.security.HadoopDefaultAuthenticator;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.hadoop.hive.serde2.io.DateWritableV2;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.stubbing.Answer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestSemanticAnalyzer {
  private static final Logger LOG = LoggerFactory.getLogger(TestSemanticAnalyzer.class.getName());

  private static Hive db;
  private static HiveConf conf;

  @BeforeClass
  public static void beforeClass() throws Exception {
    conf = new HiveConfForTest(TestSemanticAnalyzer.class);
    conf.set("hive.security.authorization.enabled", "false");
    conf.set("hive.security.authorization.manager",
        "org.apache.hadoop.hive.ql.security.authorization.plugin.sqlstd.SQLStdConfOnlyAuthorizerFactory");
    db = Hive.get(conf);

    createDatabase("other_db");

    // table1 (col1 string, col2 int)
    Table table1 = createKeyValueTable("table1");
    createKeyValueTable("table2");
    createKeyValueTable("table3");
    createPartitionedTable("table_part");
    Table tableAcid = createAcidTable("table_acid");

    createKeyValueTable("other_db", "table1");

    createView("view1", table1);
    createMaterializedView("mview1", table1);
    createMaterializedView("mview_acid", tableAcid);

    db.createRole("role1", "hive");
  }

  private static void createDatabase(String dbName) throws Exception {
    Database database = new Database();
    database.setName(dbName);
    db.createDatabase(database);
  }

  private static Table createKeyValueTable(String tableName) throws Exception {
    return createKeyValueTable("default", tableName);
  }

  private static Table createKeyValueTable(String dbName, String tableName) throws Exception {
    Table table = createSimpleTableWithColumns(dbName, tableName);
    db.createTable(table);
    return table;
  }

  private static Table createAcidTable(String tableAcid) throws HiveException {
    Table table = createSimpleTableWithColumns("default", tableAcid);
    table.setProperty("transactional", "true");
    // The table must be stored using an ACID compliant format (such as ORC)
    setOrc(table);
    db.createTable(table);
    return table;
  }

  private static void createPartitionedTable(String tablePart) throws HiveException {
    Table table = createSimpleTableWithColumns("default", tablePart);

    List<FieldSchema> partitionColumns = new ArrayList<>();
    partitionColumns.add(new FieldSchema("part_col", "string", "Partition column description"));
    table.setPartCols(partitionColumns);

    db.createTable(table);
  }

  private static void setOrc(Table table) throws HiveException {
    table.setInputFormatClass("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat");
    table.setOutputFormatClass("org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat");
    table.setSerializationLib("org.apache.hadoop.hive.ql.io.orc.OrcSerde");
  }

  private static Table createSimpleTableWithColumns(String dbName, String tableName) {
    Table table = new Table(dbName, tableName);
    List<FieldSchema> columns = new ArrayList<>();
    columns.add(new FieldSchema("key", "string", "First column"));
    columns.add(new FieldSchema("value", "int", "Second column"));
    table.setFields(columns); // Set columns
    return table;
  }

  private static void createView(String viewName, Table sourceTable) throws HiveException {
    Table view = new Table("default", viewName);
    view.setTableType(TableType.VIRTUAL_VIEW);
    view.setViewOriginalText(String.format("SELECT * FROM %s", sourceTable.getTableName()));
    view.setViewExpandedText(String.format("SELECT * FROM %s", sourceTable.getTableName()));

    db.createTable(view);
  }

  private static void createMaterializedView(String materializedViewName, Table sourceTable) throws HiveException {
    Table materializedView = new Table("default", materializedViewName);
    materializedView.setTableType(TableType.MATERIALIZED_VIEW);
    materializedView.setViewOriginalText(String.format("SELECT * FROM %s", sourceTable.getTableName()));
    materializedView.setViewExpandedText(String.format("SELECT * FROM %s", sourceTable.getTableName()));

    materializedView.getSd().setCols(sourceTable.getCols());

    MaterializedViewMetadata metadata = new MaterializedViewMetadata(
        MetaStoreUtils.getDefaultCatalog(conf),
        sourceTable.getDbName(),
        materializedViewName,
        Sets.newHashSet(sourceTable.createSourceTable()),
        mock(MaterializationSnapshot.class));
    materializedView.setMaterializedViewMetadata(metadata);

    db.createTable(materializedView);
  }

  @AfterClass
  public static void afterClass() {
    db.close(true);
  }

  @Test
  public void testNormalizeColSpec() throws Exception {
    // Hive normalizes partition spec for dates to yyyy-mm-dd format. Some versions of Java will
    // accept other formats for Date.valueOf, e.g. yyyy-m-d, and who knows what else in the future;
    // some will not accept other formats, so we cannot test normalization with them - type check
    // will fail before it can ever happen. Thus, test in isolation.
    checkNormalization("date", "2010-01-01", "2010-01-01", Date.valueOf("2010-01-01"));
    checkNormalization("date", "2010-1-01", "2010-01-01", Date.valueOf("2010-01-01"));
    checkNormalization("date", "2010-1-1", "2010-01-01", Date.valueOf("2010-01-01"));
    checkNormalization("string", "2010-1-1", "2010-1-1", "2010-1-1");

    try {
      checkNormalization("date", "foo", "", "foo"); // Bad format.
      fail("should throw");
    } catch (SemanticException ex) {
    }

    try {
      checkNormalization("date", "2010-01-01", "2010-01-01", "2010-01-01"); // Bad value type.
      fail("should throw");
    } catch (SemanticException ex) {
    }
  }


  public void checkNormalization(String colType, String originalColSpec,
      String result, Object colValue) throws SemanticException {
    final String colName = "col";
    Map<String, String> partSpec = new HashMap<String, String>();
    partSpec.put(colName, originalColSpec);
    BaseSemanticAnalyzer.normalizeColSpec(partSpec, colName, colType, originalColSpec, colValue);
    assertEquals(result, partSpec.get(colName));
    if (colValue instanceof Date) {
      DateWritableV2 dw = new DateWritableV2((Date)colValue);
      BaseSemanticAnalyzer.normalizeColSpec(partSpec, colName, colType, originalColSpec, dw);
      assertEquals(result, partSpec.get(colName));
    }
  }

  @Test
  public void testUnescapeSQLString() {
    assertEquals("abcdefg", BaseSemanticAnalyzer.unescapeSQLString("\"abcdefg\""));

    // String enclosed by single quotes.
    assertEquals("C0FFEE", BaseSemanticAnalyzer.unescapeSQLString("\'C0FFEE\'"));

    // Strings including single escaped characters.
    assertEquals("\u0000", BaseSemanticAnalyzer.unescapeSQLString("'\\0'"));
    assertEquals("\'", BaseSemanticAnalyzer.unescapeSQLString("\"\\'\""));
    assertEquals("\"", BaseSemanticAnalyzer.unescapeSQLString("'\\\"'"));
    assertEquals("\b", BaseSemanticAnalyzer.unescapeSQLString("\"\\b\""));
    assertEquals("\n", BaseSemanticAnalyzer.unescapeSQLString("'\\n'"));
    assertEquals("\r", BaseSemanticAnalyzer.unescapeSQLString("\"\\r\""));
    assertEquals("\t", BaseSemanticAnalyzer.unescapeSQLString("'\\t'"));
    assertEquals("\u001A", BaseSemanticAnalyzer.unescapeSQLString("\"\\Z\""));
    assertEquals("\\", BaseSemanticAnalyzer.unescapeSQLString("'\\\\'"));
    assertEquals("\\%", BaseSemanticAnalyzer.unescapeSQLString("\"\\%\""));
    assertEquals("\\_", BaseSemanticAnalyzer.unescapeSQLString("'\\_'"));

    // String including '\000' style literal characters.
    assertEquals("3 + 5 = \u0038", BaseSemanticAnalyzer.unescapeSQLString("'3 + 5 = \\070'"));
    assertEquals("\u0000", BaseSemanticAnalyzer.unescapeSQLString("\"\\000\""));

    // String including invalid '\000' style literal characters.
    assertEquals("256", BaseSemanticAnalyzer.unescapeSQLString("\"\\256\""));

    // String including a '\u0000' style literal characters (\u732B is a cat in Kanji).
    assertEquals("How cute \u732B are",
      BaseSemanticAnalyzer.unescapeSQLString("\"How cute \\u732B are\""));

    // String including a surrogate pair character
    // (\uD867\uDE3D is Okhotsk atka mackerel in Kanji).
    assertEquals("\uD867\uDE3D is a fish",
      BaseSemanticAnalyzer.unescapeSQLString("\"\\uD867\uDE3D is a fish\""));
  }

  @Test
  public void testSkipAuthorization() throws Exception {
    HiveConf hiveConf = new HiveConf();
    hiveConf.setBoolVar(HiveConf.ConfVars.HIVE_AUTHORIZATION_ENABLED, true);
    hiveConf.setVar(HiveConf.ConfVars.HIVE_SERVER2_SERVICE_USERS, "u1,u2");
    SessionState ss = new SessionState(hiveConf);
    ss.setIsHiveServerQuery(true);
    ss.setAuthenticator(new HadoopDefaultAuthenticator() {
      @Override
      public String getUserName() {
        return "u3";
      }
    });
    SessionState.setCurrentSessionState(ss);
    BaseSemanticAnalyzer analyzer = new BaseSemanticAnalyzer(new QueryState.Builder()
        .withHiveConf(hiveConf).nonIsolated().build(), null) {

      @Override
      public void analyzeInternal(ASTNode ast) throws SemanticException {
        // no op
      }
    };
    assertFalse(analyzer.skipAuthorization());
    hiveConf.setVar(HiveConf.ConfVars.HIVE_SERVER2_SERVICE_USERS, "u1,u2,u3");
    assertTrue(analyzer.skipAuthorization());
  }

  @Test
  public void testSelectCacheable() throws Exception {
    checkQueryCanUseCache("SELECT key from table1", true);
  }

  @Test
  public void testInsertCacheable() throws Exception {
    checkQueryCanUseCache("INSERT INTO table1 VALUES ('asdf', 2)", false);
  }

  @Test
  public void testInsertOverwriteDirectoryCacheable() throws Exception {
    checkQueryCanUseCache("INSERT OVERWRITE DIRECTORY '/tmp' SELECT key FROM table2", false);
  }

  @Test
  public void testInsertOverwriteDirectoryWithNonTrivialSubqueryCacheable() throws Exception {
    checkQueryCanUseCache("insert overwrite directory '/tmp' " +
        "SELECT a.key, MAX(b.value) AS MAX_VALUE, COUNT(DISTINCT b.key) AS UNIQUE_KEYS, AVG(c.value) AS VALS " +
            "FROM table1 a " +
            "JOIN table2 b ON a.key = b.key " +
            "JOIN table3 c ON a.key = c.key " +
            "GROUP BY a.key HAVING AVG(LENGTH(a.key) + LENGTH(b.key)) > 5 " +
            "ORDER BY MAX_VALUE DESC, UNIQUE_KEYS ASC"
        , false);
  }

  private void checkQueryCanUseCache(String query, boolean canUseCache) throws Exception {
    conf.setBoolVar(HiveConf.ConfVars.HIVE_QUERY_RESULTS_CACHE_ENABLED, true);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_SERVER2_ENABLE_DOAS, false);
    QueryResultsCache.initialize(conf);
    QueryResultsCache cache = QueryResultsCache.getInstance();
    String cacheDirPath = cache.getCacheDirPath().toUri().getPath();

    SessionState.start(conf);
    Context ctx = new Context(conf);
    ASTNode astNode = ParseUtils.parse(query, ctx);
    QueryState queryState = new QueryState.Builder().withHiveConf(conf).build();

    SemanticAnalyzer analyzer = spy((SemanticAnalyzer) SemanticAnalyzerFactory.get(queryState, astNode));

    analyzer.initCtx(ctx);

    List<Operator<?>> capturedValues = new ArrayList<>();
    doAnswer((Answer<Operator<?>>) invocation -> {
      Operator<?> fileSinkOperator = (Operator<?>) invocation.callRealMethod(); // Call the actual method
      capturedValues.add(fileSinkOperator);
      return fileSinkOperator;
    }).when(analyzer).genFileSinkPlan(anyString(), any(QB.class), any(Operator.class));

    analyzer.analyze(astNode, ctx);

    // this is a soft assertion, and doesn't reflect the goal of this unit test,
    assertEquals("genFileSinkPlan is supposed to be called once during semantic analysis",
        1, capturedValues.size());
    FileSinkOperator operator = (FileSinkOperator) capturedValues.get(0);
    String finalPath = operator.getConf().getDestPath().toUri().toString();

    if (canUseCache) {
      Assert.assertTrue(String.format("Final path %s is not in the cache folder (%s), which is unexpected",
          finalPath, cacheDirPath), finalPath.contains(cacheDirPath));
    } else {
      assertFalse(String.format("Final path %s is in cache folder (%s), which is unexpected",
          finalPath, cacheDirPath), finalPath.contains(cacheDirPath));
    }
  }

  @Test
  public void testQueryTypes() throws Exception {
    // QUERY
    checkQueryType("SELECT key FROM table1", QueryType.DQL, "QUERY");
    checkQueryType("WITH a AS (SELECT key FROM table1) SELECT * FROM a", QueryType.DQL, "QUERY");
    checkQueryType("SELECT key FROM table_non_existing", QueryType.DQL, "QUERY");
    checkQueryType("WITH a AS (SELECT key FROM table_non_existing) SELECT * FROM a", QueryType.DQL, "QUERY");
    checkQueryType("SELECT a.value, b.value FROM table1 a JOIN table2 b ON a.key = b.key", QueryType.DQL, "QUERY");

    // STATS
    /*
     * The different operations for ANALYZE commands shows the current behavior, which is reflected in every
     * q.out files. Changing this would overwrite/break many q.outs (TODO: HIVE-28750), and the sqlKind approach doesn't
     * work there as there is no 'ANALYZE' sqlKind. However, the ANALYZE queries can still be identified by the
     * dedicated QueryType.STATS enum value, making them queryable in query history.
     */
    checkQueryType("ANALYZE TABLE table1 COMPUTE STATISTICS", QueryType.STATS, "QUERY");
    checkQueryType("ANALYZE TABLE table1 COMPUTE STATISTICS FOR COLUMNS", QueryType.STATS, "ANALYZE_TABLE");

    // DML
    checkQueryType("INSERT INTO table1 VALUES ('1', 1)", QueryType.DML, "INSERT");
    checkQueryType("INSERT OVERWRITE TABLE table1 SELECT * FROM table2", QueryType.DML, "INSERT");
    checkQueryType("INSERT OVERWRITE DIRECTORY '/' SELECT * FROM table2", QueryType.DML, "INSERT");
    checkQueryType("UPDATE table_acid SET value = 2 WHERE key = '1'", QueryType.DML, "UPDATE");
    checkQueryType("DELETE FROM table_acid WHERE key = '1'", QueryType.DML, "DELETE");
    checkQueryType("MERGE INTO table_acid AS target USING table1 AS source ON source.key = target.key " +
        "WHEN MATCHED THEN UPDATE SET key = 3 WHEN NOT MATCHED THEN INSERT VALUES ('3', 4)", QueryType.DML, "MERGE");
    checkQueryType("LOAD DATA INPATH '/data.csv' INTO TABLE table1", QueryType.DML, "LOAD");

    // DDL
    // FIXME: SHOW [...] commands are more like DQL, see: HIVE-28754
    checkQueryType("SHOW DATABASES", QueryType.DDL, "SHOWDATABASES");
    checkQueryType("SHOW TABLES", QueryType.DDL, "SHOWTABLES");
    checkQueryType("CREATE DATABASE test_database_to_create", QueryType.DDL, "CREATEDATABASE");
    checkQueryType("CREATE EXTERNAL TABLE test_part(id int) PARTITIONED BY(dt string) STORED AS ORC", QueryType.DDL,
        "CREATETABLE");
    checkQueryType("CREATE TABLE t AS SELECT * FROM table_acid", QueryType.DDL, "CREATETABLE_AS_SELECT");
    checkQueryType("ALTER TABLE table_part ADD PARTITION (part_col='3')", QueryType.DDL, "ALTERTABLE_ADDPARTS");
    checkQueryType("DROP TABLE table1", QueryType.DDL, "DROPTABLE");
    checkQueryType("CREATE TABLE target AS SELECT * FROM table1", QueryType.DDL, "CREATETABLE_AS_SELECT");
    checkQueryType("TRUNCATE TABLE table1", QueryType.DDL, "TRUNCATETABLE");
    // DDL: view
    checkQueryType("CREATE VIEW v1 AS SELECT * FROM table1", QueryType.DDL, "CREATEVIEW");
    checkQueryType("DROP VIEW IF EXISTS v1", QueryType.DDL, "DROPVIEW");
    checkQueryType("ALTER VIEW view1 AS SELECT * FROM table1", QueryType.DDL, "ALTERVIEW_AS");
    // DDL: materialized view
    checkQueryType("CREATE MATERIALIZED VIEW mv1 AS SELECT * FROM table_acid", QueryType.DDL,
        "CREATE_MATERIALIZED_VIEW");
    checkQueryType("DROP MATERIALIZED VIEW IF EXISTS mv1", QueryType.DDL, "DROP_MATERIALIZED_VIEW");
    checkQueryType("ALTER MATERIALIZED VIEW mview_acid ENABLE REWRITE", QueryType.DDL,
        "ALTER_MATERIALIZED_VIEW_REWRITE");
    checkQueryType("ALTER MATERIALIZED VIEW mview_acid REBUILD", QueryType.DDL, "ALTER_MATERIALIZED_VIEW_REBUILD");
    checkQueryType("DESCRIBE FORMATTED table_acid", QueryType.DDL, "DESCTABLE");

    // FIXME: HIVE-28753 to classify acid table export operation as 'EXPORT'
    checkQueryType("EXPORT TABLE table_acid TO '/path'", QueryType.DDL, "QUERY");
    // EXPORT non-acid table is handled by ExportSemanticAnalyzer, the same characteristics should apply
    checkQueryType("EXPORT TABLE table1 TO '/path'", QueryType.DDL, "EXPORT");

    //DCL: basically, subclasses of AbstractPrivilegeAnalyzer
    checkQueryType("GRANT ROLE role1 TO USER user1", QueryType.DCL, "GRANT_ROLE");
    checkQueryType("REVOKE ROLE role1 FROM USER user1", QueryType.DCL, "REVOKE_ROLE");

    // OTHER
    // EXPLAIN is a utility, cannot classified as any of the categories above
    checkQueryType("EXPLAIN SELECT key FROM table1", QueryType.DQL, "EXPLAIN");
    checkQueryType("EXPLAIN INSERT INTO table1 VALUES ('1', 1)", QueryType.DQL, "EXPLAIN");

    // some commands that are handled by DDL analyzers but not DDLs in fact
    checkQueryType("MSCK REPAIR TABLE table_part", QueryType.OTHER, "MSCK");
    checkQueryType("ALTER TABLE table_acid COMPACT 'major'", QueryType.OTHER, "ALTERTABLE_COMPACT");

    // TCL commands that we classify as QueryType.OTHER (and don't really support at the moment)
    checkQueryType("COMMIT", QueryType.OTHER, "COMMIT");
    checkQueryType("START TRANSACTION", QueryType.OTHER, "START TRANSACTION");
    checkQueryType("ROLLBACK", QueryType.OTHER, "ROLLBACK");

  }

  private void checkQueryType(String query, QueryProperties.QueryType expectedQueryType, String expectedOperation)
      throws Exception {
    SessionState.start(new SessionState(conf));
    Context ctx = new Context(conf);
    ASTNode astNode = ParseUtils.parse(query, ctx);
    QueryState queryState = new QueryState.Builder().withHiveConf(conf).build();
    HiveConf.setVar(conf, HiveConf.ConfVars.HIVE_QUERY_ID, "test_query_id");
    SessionState.get().addQueryState("test_query_id", queryState);
    // RewriteSemanticAnalyzer needs a txn manager that supportsAcid()
    HiveTxnManager txnManager = mock(DbTxnManager.class);
    when(txnManager.supportsAcid()).thenReturn(true);
    queryState.setTxnManager(txnManager);

    BaseSemanticAnalyzer analyzer = spy(SemanticAnalyzerFactory.get(queryState, astNode));

    analyzer.initCtx(ctx);
    try {
      analyzer.analyze(astNode, ctx);
    } catch (SemanticException e) {
      LOG.info("Ignoring semantic exception because the inner state of the Semantic Analyzer still can and will be " +
          "asserted in this unit test.", e);
    } finally {
      analyzer.endAnalysis(astNode); // this is called by Compiler in production
    }

    QueryType queryType = analyzer.getQueryProperties().getQueryType();
    assertEquals(String.format("Expected query type for query '%s' is '%s', seen '%s'", query, expectedQueryType,
        queryType), expectedQueryType, queryType);
    String operationOrSqlKind = queryState.getSqlKind() == null ? queryState.getCommandType() :
        queryState.getSqlKind().toString();
    assertEquals(String.format("Expected operation(or sqlKind) for query '%s' is '%s', seen '%s'", query,
        expectedOperation, operationOrSqlKind), expectedOperation, operationOrSqlKind);
  }

  @Test
  public void testUsedTables() throws Exception {
    checkTablesUsed("SELECT key FROM table1", Sets.newHashSet("default.table1"));
    checkTablesUsed("INSERT OVERWRITE TABLE table1 SELECT * FROM table2", Sets.newHashSet("default.table1",
        "default.table2"));
    checkTablesUsed("INSERT OVERWRITE TABLE table1 SELECT * FROM other_db.table1",
        Sets.newHashSet("default.table1", "other_db.table1"));
    checkTablesUsed("SELECT a.value, b.value FROM table1 a JOIN table2 b ON a.key = b.key",
        Sets.newHashSet("default.table1",
            "default.table2"));
  }

  private void checkTablesUsed(String query, Set<String> tables) throws Exception {
    SessionState.start(conf);
    Context ctx = new Context(conf);
    ASTNode astNode = ParseUtils.parse(query, ctx);
    QueryState queryState = new QueryState.Builder().withHiveConf(conf).build();
    SemanticAnalyzer analyzer = spy((SemanticAnalyzer) SemanticAnalyzerFactory.get(queryState, astNode));
    analyzer.initCtx(ctx);
    analyzer.analyze(astNode, ctx);
    analyzer.endAnalysis(astNode);

    Set<String> result = analyzer.getQueryProperties().getUsedTables();

    Assert.assertEquals(new TreeSet<>(tables), new TreeSet<>(result));
  }

  @Test
  public void testMaterializeCTEWithCBODisabled() throws Exception {
    testMaterializeCTEUsesDDLFactory(false);
  }

  @Test
  public void testMaterializeCTEWithCBOEnabled() throws Exception {
    testMaterializeCTEUsesDDLFactory(true);
  }

  private void testMaterializeCTEUsesDDLFactory(boolean cboEnabled) throws Exception {
    HiveConf testConf = new HiveConf(conf);
    testConf.setBoolVar(HiveConf.ConfVars.HIVE_CBO_ENABLED, cboEnabled);
    testConf.setIntVar(HiveConf.ConfVars.HIVE_CTE_MATERIALIZE_THRESHOLD, 1);

    SessionState.start(testConf);
    Context ctx = new Context(testConf);

    String query = "WITH cte AS (SELECT COUNT(*) AS cnt FROM table1) SELECT * FROM cte";

    ASTNode astNode = ParseUtils.parse(query, ctx);
    QueryState queryState = new QueryState.Builder().withHiveConf(testConf).build();
    BaseSemanticAnalyzer analyzer = SemanticAnalyzerFactory.get(queryState, astNode);
    analyzer.initCtx(ctx);

    try (MockedStatic<DDLSemanticAnalyzerFactory> mocked =
            mockStatic(DDLSemanticAnalyzerFactory.class, CALLS_REAL_METHODS)) {
      BaseSemanticAnalyzer[] cteAnalyzer = new BaseSemanticAnalyzer[1];

      mocked.when(() -> DDLSemanticAnalyzerFactory.getAnalyzer(any(ASTNode.class), any(QueryState.class)))
          .thenAnswer(invocation -> {
            BaseSemanticAnalyzer result = (BaseSemanticAnalyzer) invocation.callRealMethod();
            if (invocation.getArgument(0, ASTNode.class).getType() == HiveParser.TOK_CREATETABLE) {
              cteAnalyzer[0] = result;
            }
            return result;
          });

      analyzer.analyze(astNode, ctx);

      assertNotNull("DDLSemanticAnalyzerFactory should be called for CTE materialization", cteAnalyzer[0]);
      assertTrue("CTE materialization should use CreateTableAnalyzer",
          cteAnalyzer[0] instanceof CreateTableAnalyzer);
    }
  }

  // ==== HIVE-29580: duplicate column aliases escaping a subquery/CTE boundary ====

  private BaseSemanticAnalyzer analyzeWithCbo(String query) throws Exception {
    return analyzeWithCbo(query, false);
  }

  private BaseSemanticAnalyzer analyzeWithCbo(String query, boolean returnPath) throws Exception {
    HiveConf cboConf = new HiveConf(conf);
    cboConf.setBoolVar(HiveConf.ConfVars.HIVE_CBO_ENABLED, true);
    cboConf.setBoolVar(HiveConf.ConfVars.HIVE_CBO_RETPATH_HIVEOP, returnPath);
    SessionState.start(cboConf);
    Context ctx = new Context(cboConf);
    ASTNode astNode = ParseUtils.parse(query, ctx);
    QueryState queryState = new QueryState.Builder().withHiveConf(cboConf).build();
    BaseSemanticAnalyzer analyzer = SemanticAnalyzerFactory.get(queryState, astNode);
    analyzer.initCtx(ctx);
    try {
      analyzer.analyze(astNode, ctx);
    } finally {
      analyzer.endAnalysis(astNode);
    }
    return analyzer;
  }

  private void assertCboRejectsAmbiguous(String query, String expectedReference) {
    SemanticException e = assertThrows(SemanticException.class, () -> analyzeWithCbo(query));
    assertTrue(e.getMessage(),
        e.getMessage().contains("Ambiguous column reference " + expectedReference));
  }

  @Test
  public void testCboRejectsAmbiguousReferenceAcrossCteBoundary() {
    assertCboRejectsAmbiguous(
        "with bse as (select 'a' as c, 'b' as c), tpm as (select * from bse) select tpm.c from tpm",
        "c in tpm");
  }

  @Test
  public void testCboAmbiguityMarkerSurvivesWindowingProjection() {
    assertCboRejectsAmbiguous(
        "select x.c from (select distinct *, rank() over (order by d) r"
            + " from (select 'a' as c, 'b' as c, 'x' as d) t) x",
        "c in x");
  }

  @Test
  public void testCboToleratesUnionDistinctWithDuplicateAliases() throws Exception {
    // UNION DISTINCT is rewritten into SELECT DISTINCT * whose group by references are
    // synthesized by genSelectDIAST; despite the duplicate output alias this must compile
    assertNotNull(analyzeWithCbo("select x.key, z.value, y.value"
        + " from table1 x join table2 y on x.key = y.key"
        + " join (select * from table1 union select * from table2) z on x.value = z.value"
        + " union"
        + " select x.key, z.value, y.value"
        + " from table1 x join table2 y on x.key = y.key"
        + " join (select * from table1 union select * from table2) z on x.value = z.value"));
  }

  @Test
  public void testCboRejectsReferenceLaunderedThroughDistinctStar() {
    // the DISTINCT * rewrite clears the markers for its synthesized group by references;
    // they must be reapplied to the group by output or the outer reference silently binds
    assertCboRejectsAmbiguous(
        "select x.c from (select distinct * from (select 'a' as c, 'b' as c) t) x",
        "c in x");
  }

  @Test
  public void testCboRejectsReferenceAcrossUnionDistinctBoundary() {
    // UNION DISTINCT goes through the same DISTINCT * rewrite as above
    assertCboRejectsAmbiguous(
        "select z.c from (select 'a' as c, 'b' as c union select 'x' as c, 'y' as c) z",
        "c in z");
  }

  @Test
  public void testCboRejectsHavingReferenceOverDistinctDuplicate() {
    // resolves against the group by output's exprResolver RR; also pins the readable
    // message (without the alias copy in the re-mark loop it prints the expression tree)
    assertCboRejectsAmbiguous(
        "select distinct * from (select 'a' as c, 'b' as c) t having c = 'a'",
        "c in t");
  }

  @Test
  public void testCboToleratesCteColumnListRenamingDuplicateColumns() throws Exception {
    // the explicit column list renames positionally, so renamed.a is unambiguous
    assertNotNull(analyzeWithCbo(
        "with bse as (select 'a' as c, 'b' as c), renamed(a, b) as (select * from bse)"
            + " select renamed.a from renamed"));
  }

  @Test
  public void testCboRejectsReferenceWhenUnlistedColumnCollidesWithColumnListName() {
    // the column list renames only the first column; the second column's own alias collides
    // with the assigned name, so the reference is ambiguous again
    assertCboRejectsAmbiguous(
        "with renamed(a) as (select 'x' as c, 'y' as a) select renamed.a from renamed",
        "a in renamed");
  }

  @Test
  public void testCboAmbiguityChecksAreReturnPathInvariant() throws Exception {
    // the marker mechanism runs during plan construction, which both values of
    // hive.cbo.returnpath.hiveop share; retpath=true additionally drives the operator
    // conversion over the marked (and re-aliased) group by RowResolvers
    String[] rejected = {
        "with bse as (select 'a' as c, 'b' as c), tpm as (select * from bse) select tpm.c from tpm",
        "select x.c from (select distinct * from (select 'a' as c, 'b' as c) t) x",
        "select z.c from (select 'a' as c, 'b' as c union select 'x' as c, 'y' as c) z"};
    String[] tolerated = {
        "select * from (select 'a' as c, 'b' as c) t",
        "select distinct * from (select 'a' as c, 'b' as c) t",
        "with bse as (select 'a' as c, 'b' as c), renamed(a, b) as (select * from bse)"
            + " select renamed.a from renamed"};
    for (String query : rejected) {
      SemanticException e = assertThrows(SemanticException.class, () -> analyzeWithCbo(query, true));
      assertTrue(e.getMessage(), e.getMessage().contains("Ambiguous column reference"));
    }
    for (String query : tolerated) {
      assertNotNull(analyzeWithCbo(query, true));
    }
  }

  private static ColumnInfo stringCol(String internalName, String tab, String alias, boolean markedAmbiguous) {
    ColumnInfo colInfo = new ColumnInfo(internalName, TypeInfoFactory.stringTypeInfo, tab, false);
    colInfo.setAlias(alias);
    colInfo.setAmbiguousName(markedAmbiguous);
    return colInfo;
  }

  private SemanticAnalyzer newAnalyzerForDirectCalls() throws Exception {
    SessionState.start(conf);
    QueryState queryState = new QueryState.Builder().withHiveConf(conf).build();
    SemanticAnalyzer analyzer = new SemanticAnalyzer(queryState);
    analyzer.initCtx(new Context(conf));
    // genColListRegex consults tableMask, which analyzeInternal normally initializes
    analyzer.tableMask = new TableMask(analyzer, conf, true);
    return analyzer;
  }

  private static ASTNode allColRef() {
    return new ASTNode(new CommonToken(HiveParser.TOK_ALLCOLREF, "TOK_ALLCOLREF"));
  }

  @Test
  public void testGenColListRegexPropagatesAmbiguousNameMarker() throws Exception {
    SemanticAnalyzer analyzer = newAnalyzerForDirectCalls();
    RowResolver input = new RowResolver();
    input.put("t", "c", stringCol("_c0", "t", "c", true));
    input.put("t", "d", stringCol("_c1", "t", "d", false));
    RowResolver output = new RowResolver();

    analyzer.genColListRegex(".*", "t", allColRef(), new ArrayList<>(),
        new HashSet<>(), input, null, 0, output, new ArrayList<>(Arrays.asList("t")), false);

    assertTrue(output.get("t", "c").hasAmbiguousName());
    assertFalse(output.get("t", "d").hasAmbiguousName());
  }

  @Test
  public void testGenColListRegexPropagatesAmbiguousNameMarkerForNamedJoin() throws Exception {
    SemanticAnalyzer analyzer = newAnalyzerForDirectCalls();
    RowResolver colSrcRR = new RowResolver();
    colSrcRR.put("l", "c", stringCol("_l0", "l", "c", true));
    colSrcRR.put("r", "c", stringCol("_r0", "r", "c", false));
    colSrcRR.setNamedJoinInfo(new NamedJoinInfo(Arrays.asList("l", "r"), Arrays.asList("c"), JoinType.INNER));
    RowResolver output = new RowResolver();

    analyzer.genColListRegex(".*", null, allColRef(), new ArrayList<>(),
        new HashSet<>(), colSrcRR, colSrcRR, 0, output, new ArrayList<>(Arrays.asList("l", "r")), false);

    assertTrue(output.get("l", "c").hasAmbiguousName());
  }

  // ==== HIVE-19255: an INSERT column list is applied after ORDER/SORT/DISTRIBUTE/CLUSTER BY and LIMIT ====

  /** How a statement is planned: legacy planner only, CBO, or CBO with the return path. */
  private enum Planner {
    CBO_OFF, CBO_ON, RETURN_PATH
  }

  /** Analyzes a statement without translating it to tasks, so the operator tree stays connected. */
  private static SemanticAnalyzer analyzeLogical(String query, Planner planner) throws Exception {
    HiveConf planConf = new HiveConf(conf);
    planConf.setBoolVar(HiveConf.ConfVars.HIVE_CBO_ENABLED, planner != Planner.CBO_OFF);
    planConf.setBoolVar(HiveConf.ConfVars.HIVE_CBO_RETPATH_HIVEOP, planner == Planner.RETURN_PATH);
    // column statistics gathering adds a sort step of its own
    planConf.setBoolVar(HiveConf.ConfVars.HIVE_STATS_COL_AUTOGATHER, false);
    SessionState.start(planConf);
    Context ctx = new Context(planConf);
    ExplainConfiguration explainConfig = new ExplainConfiguration();
    explainConfig.setLogical(true);
    ctx.setExplainConfig(explainConfig);
    ASTNode astNode = ParseUtils.parse(query, ctx);
    QueryState queryState = new QueryState.Builder().withHiveConf(planConf).build();
    SemanticAnalyzer analyzer = (SemanticAnalyzer) SemanticAnalyzerFactory.get(queryState, astNode);
    analyzer.initCtx(ctx);
    try {
      analyzer.analyze(astNode, ctx);
    } finally {
      analyzer.endAnalysis(astNode);
    }
    return analyzer;
  }

  private static <T extends Operator<?>> List<T> operators(SemanticAnalyzer analyzer, Class<T> type) {
    List<T> found = new ArrayList<>();
    Set<Operator<?>> seen = new HashSet<>();
    List<Operator<?>> pending = new ArrayList<>(analyzer.getParseContext().getTopOps().values());
    while (!pending.isEmpty()) {
      Operator<?> op = pending.remove(pending.size() - 1);
      if (seen.add(op)) {
        if (type.isInstance(op)) {
          found.add(type.cast(op));
        }
        pending.addAll(op.getChildOperators());
      }
    }
    return found;
  }

  private static FileSinkOperator fileSinkFor(SemanticAnalyzer analyzer, String table) {
    for (FileSinkOperator fs : operators(analyzer, FileSinkOperator.class)) {
      if (fs.getConf().getTableInfo() != null && table.equals(fs.getConf().getTableInfo().getTableName())) {
        return fs;
      }
    }
    throw new AssertionError("no file sink for " + table);
  }

  /** The table written by the only file sink below {@code op}. */
  private static String downstreamTable(Operator<?> op) {
    while (!(op instanceof FileSinkOperator)) {
      assertEquals(op.toString(), 1, op.getChildOperators().size());
      op = op.getChildOperators().get(0);
    }
    return ((FileSinkOperator) op).getConf().getTableInfo().getTableName();
  }

  private static ReduceSinkOperator sortStep(SemanticAnalyzer analyzer) {
    List<ReduceSinkOperator> sinks = operators(analyzer, ReduceSinkOperator.class);
    assertEquals(sinks.toString(), 1, sinks.size());
    return sinks.get(0);
  }

  /**
   * Names what an expression over the input of {@code current} is made of, traced back to the output of the nearest
   * table scan, script, UDTF or lateral view join: a column name of that output, or "null" for a NULL constant.
   */
  private static String source(ExprNodeDesc expr, Operator<?> current) throws SemanticException {
    // backtrack applies the column map of its terminal operator too, so stop at the operator below the origin
    Operator<?> below = current;
    Operator<?> origin = current.getParentOperators().get(0);
    while (!(origin instanceof TableScanOperator || origin instanceof ScriptOperator
        || origin instanceof UDTFOperator || origin instanceof LateralViewJoinOperator)) {
      below = origin;
      origin = origin.getParentOperators().get(0);
    }
    return describe(ExprNodeDescUtils.backtrack(expr, current, below));
  }

  private static String describe(ExprNodeDesc expr) {
    if (expr instanceof ExprNodeColumnDesc) {
      return ((ExprNodeColumnDesc) expr).getColumn();
    }
    if (expr instanceof ExprNodeConstantDesc) {
      return String.valueOf(((ExprNodeConstantDesc) expr).getValue());
    }
    if (expr instanceof ExprNodeGenericFuncDesc && expr.getChildren().size() == 1) {
      // a cast to the target column type
      return describe(expr.getChildren().get(0));
    }
    return expr.getExprString();
  }

  private static List<String> sources(List<ExprNodeDesc> exprs, Operator<?> current) throws SemanticException {
    List<String> names = new ArrayList<>();
    for (ExprNodeDesc expr : exprs) {
      names.add(source(expr, current));
    }
    return names;
  }

  /** The source of each column the file sink writes, in target table order. */
  private static List<String> written(FileSinkOperator fs) throws SemanticException {
    List<ExprNodeDesc> columns = new ArrayList<>();
    for (ColumnInfo column : fs.getParentOperators().get(0).getSchema().getSignature()) {
      columns.add(new ExprNodeColumnDesc(column));
    }
    return sources(columns, fs);
  }

  private static List<String> sortKeys(ReduceSinkOperator rs) throws SemanticException {
    return sources(rs.getConf().getKeyCols(), rs);
  }

  private static List<String> partitionKeys(ReduceSinkOperator rs) throws SemanticException {
    return sources(rs.getConf().getPartitionCols(), rs);
  }

  @Test
  public void testInsertColumnListWithDistributeBySortByNames() throws Exception {
    // table2 (key string, value int); the list names the columns in another order than the table
    for (Planner planner : Planner.values()) {
      SemanticAnalyzer analyzer = analyzeLogical("insert into table2 (value, key) select value, key from table1 "
          + "distribute by key sort by value desc", planner);
      ReduceSinkOperator rs = sortStep(analyzer);
      assertEquals(planner.name(), Arrays.asList("key"), partitionKeys(rs));
      assertEquals(planner.name(), Arrays.asList("value"), sortKeys(rs));
      assertEquals(planner.name(), "-", rs.getConf().getOrder());
      assertEquals(planner.name(), Arrays.asList("key", "value"), written(fileSinkFor(analyzer, "default.table2")));
    }
  }

  @Test
  public void testInsertColumnListWithClusterBy() throws Exception {
    for (Planner planner : Planner.values()) {
      SemanticAnalyzer analyzer = analyzeLogical(
          "insert into table2 (value, key) select value, key from table1 cluster by key", planner);
      ReduceSinkOperator rs = sortStep(analyzer);
      assertEquals(planner.name(), Arrays.asList("key"), partitionKeys(rs));
      assertEquals(planner.name(), Arrays.asList("key"), sortKeys(rs));
      assertEquals(planner.name(), Arrays.asList("key", "value"), written(fileSinkFor(analyzer, "default.table2")));
    }
  }

  @Test
  public void testInsertColumnListWithOrderByNameAndPosition() throws Exception {
    for (Planner planner : Planner.values()) {
      for (String orderBy : new String[] {"value", "1"}) {
        SemanticAnalyzer analyzer = analyzeLogical(
            "insert into table2 (value, key) select value, key from table1 order by " + orderBy, planner);
        String context = planner + " order by " + orderBy;
        assertEquals(context, Arrays.asList("value"), sortKeys(sortStep(analyzer)));
        assertEquals(context, Arrays.asList("key", "value"), written(fileSinkFor(analyzer, "default.table2")));
      }
    }
  }

  @Test
  public void testInsertColumnListSortByWithLimitSortsBothStepsOnSameColumn() throws Exception {
    // the LIMIT adds a second sort step; both must sort on the select list column, including when a name repeats
    for (Planner planner : Planner.values()) {
      for (String select : new String[] {"value, key", "value, key as value"}) {
        SemanticAnalyzer analyzer = analyzeLogical("insert into table2 (value, key) select " + select
            + " from table1 sort by value desc limit 3", planner);
        List<ReduceSinkOperator> sinks = operators(analyzer, ReduceSinkOperator.class);
        String context = planner + " select " + select;
        assertEquals(context, 2, sinks.size());
        String first = sortKeys(sinks.get(0)).get(0);
        assertEquals(context, Arrays.asList(first), sortKeys(sinks.get(1)));
        if ("value, key".equals(select)) {
          assertEquals(context, "value", first);
        }
      }
    }
  }

  @Test
  public void testInsertColumnListFillsOmittedColumnsAfterSort() throws Exception {
    for (Planner planner : Planner.values()) {
      SemanticAnalyzer analyzer = analyzeLogical(
          "insert into table2 (value) select value from table1 sort by value", planner);
      assertEquals(planner.name(), Arrays.asList("value"), sortKeys(sortStep(analyzer)));
      assertEquals(planner.name(), Arrays.asList("null", "value"), written(fileSinkFor(analyzer, "default.table2")));
    }
  }

  @Test
  public void testInsertColumnListWithOrderByColumnNotSelected() throws Exception {
    // not CBO_OFF: without CBO, ORDER BY cannot name a column outside the select list, also without an INSERT
    for (Planner planner : new Planner[] {Planner.CBO_ON, Planner.RETURN_PATH}) {
      SemanticAnalyzer analyzer = analyzeLogical(
          "insert into table2 (value) select key from table1 order by value limit 2", planner);
      for (ReduceSinkOperator rs : operators(analyzer, ReduceSinkOperator.class)) {
        assertEquals(planner.name(), Arrays.asList("value"), sortKeys(rs));
      }
      // the sort column is not written: key gets NULL and value gets the selected key
      assertEquals(planner.name(), Arrays.asList("null", "key"), written(fileSinkFor(analyzer, "default.table2")));
    }
  }

  @Test
  public void testInsertColumnListSortsBeforeTypeConversion() throws Exception {
    // the int column value goes to the string column key; the rows are ordered as ints, then converted
    for (Planner planner : Planner.values()) {
      SemanticAnalyzer analyzer = analyzeLogical(
          "insert into table2 (key) select value from table1 order by value limit 2", planner);
      List<ReduceSinkOperator> sinks = operators(analyzer, ReduceSinkOperator.class);
      assertFalse(planner.name(), sinks.isEmpty());
      for (ReduceSinkOperator rs : sinks) {
        assertEquals(planner.name(), Arrays.asList("value"), sortKeys(rs));
        assertEquals(planner.name(), "int", rs.getConf().getKeyCols().get(0).getTypeString());
      }
      FileSinkOperator fs = fileSinkFor(analyzer, "default.table2");
      assertEquals(planner.name(), Arrays.asList("value", "null"), written(fs));
      assertEquals(planner.name(), "string",
          fs.getParentOperators().get(0).getSchema().getSignature().get(0).getType().getTypeName());
    }
  }

  @Test
  public void testInsertColumnListWithSelectStar() throws Exception {
    // * and t.* output (key, value); the list sends key to value and value to key
    for (Planner planner : Planner.values()) {
      for (String select : new String[] {"* from table1", "t.* from table1 t"}) {
        SemanticAnalyzer analyzer = analyzeLogical(
            "insert into table2 (value, key) select " + select + " order by key", planner);
        String context = planner + " select " + select;
        assertEquals(context, Arrays.asList("key"), sortKeys(sortStep(analyzer)));
        assertEquals(context, Arrays.asList("value", "key"), written(fileSinkFor(analyzer, "default.table2")));
      }
    }
  }

  @Test
  public void testInsertColumnListWidthMismatchIsRejected() {
    for (Planner planner : Planner.values()) {
      SemanticException e = assertThrows(planner.name(), SemanticException.class, () -> analyzeLogical(
          "insert into table2 (key, value) select key from table1 sort by key", planner));
      assertTrue(e.getMessage(), e.getMessage().contains("select produces 1 columns"));
    }
  }

  @Test
  public void testInsertWithoutColumnListAddsNoProjection() throws Exception {
    SemanticAnalyzer analyzer = analyzeLogical("insert into table2 select key, value from table1", Planner.CBO_OFF);
    String dest = analyzer.getQB().getParseInfo().getClauseNames().iterator().next();
    Operator<?> input = fileSinkFor(analyzer, "default.table2").getParentOperators().get(0);
    assertSame(input, analyzer.genInsertColumnListPlan(dest, analyzer.getQB(), input));
  }

  @Test
  public void testMultiInsertAppliesEachColumnList() throws Exception {
    for (Planner planner : Planner.values()) {
      SemanticAnalyzer analyzer = analyzeLogical("from table1 "
          + "insert into table2 (value, key) select value, key sort by value "
          + "insert into table3 (key) select key sort by key", planner);
      assertEquals(planner.name(), Arrays.asList("key", "value"), written(fileSinkFor(analyzer, "default.table2")));
      assertEquals(planner.name(), Arrays.asList("key", "null"), written(fileSinkFor(analyzer, "default.table3")));
      Map<String, List<String>> sortKeysByTable = new HashMap<>();
      for (ReduceSinkOperator rs : operators(analyzer, ReduceSinkOperator.class)) {
        sortKeysByTable.put(downstreamTable(rs), sortKeys(rs));
      }
      assertEquals(planner.name(), Arrays.asList("value"), sortKeysByTable.get("default.table2"));
      assertEquals(planner.name(), Arrays.asList("key"), sortKeysByTable.get("default.table3"));
    }
  }

  @Test
  public void testInsertColumnListWithSelectDistinctStar() throws Exception {
    // select distinct * outputs (key, value); the list sends key to value and value to key
    for (Planner planner : Planner.values()) {
      SemanticAnalyzer analyzer = analyzeLogical(
          "insert into table2 (value, key) select distinct * from table1 order by key", planner);
      assertEquals(planner.name(), Arrays.asList("value", "key"), written(fileSinkFor(analyzer, "default.table2")));
    }
  }

  @Test
  public void testInsertColumnListMapsScriptOutputNotArguments() throws Exception {
    // the script reads its arguments as written; the list then maps x to value and y to key
    SemanticAnalyzer analyzer = analyzeLogical("insert into table2 (value, key) "
        + "select transform(key, value) using 'cat' as (x string, y int) from table1 order by x", Planner.CBO_ON);
    ScriptOperator script = operators(analyzer, ScriptOperator.class).get(0);
    Operator<?> arguments = script.getParentOperators().get(0);
    List<ExprNodeDesc> argumentColumns = new ArrayList<>();
    for (ColumnInfo column : arguments.getSchema().getSignature()) {
      argumentColumns.add(new ExprNodeColumnDesc(column));
    }
    assertEquals(Arrays.asList("key", "value"), sources(argumentColumns, script));
    List<String> scriptOutputs = new ArrayList<>();
    for (ColumnInfo column : script.getSchema().getSignature()) {
      scriptOutputs.add(column.getInternalName());
    }
    assertEquals(Arrays.asList(scriptOutputs.get(1), scriptOutputs.get(0)),
        written(fileSinkFor(analyzer, "default.table2")));
    assertEquals(Arrays.asList(scriptOutputs.get(0)), sortKeys(sortStep(analyzer)));
  }

  @Test
  public void testInsertColumnListCountsScriptOutputColumns() throws Exception {
    // two arguments, one output column for one listed target column
    SemanticAnalyzer analyzer = analyzeLogical("insert into table2 (key) "
        + "select transform(key, value) using 'cat' as (x string) from table1", Planner.CBO_ON);
    List<String> written = written(fileSinkFor(analyzer, "default.table2"));
    assertEquals(2, written.size());
    assertEquals("null", written.get(1));
  }

  @Test
  public void testInsertColumnListMapsUdtfOutput() throws Exception {
    // not RETURN_PATH: it fails on a UDTF under ORDER BY in PlanModifierUtil.fixTopOBSchema, also without an INSERT
    for (Planner planner : new Planner[] {Planner.CBO_OFF, Planner.CBO_ON}) {
      SemanticAnalyzer analyzer = analyzeLogical("insert into table2 (value, key) "
          + "select inline(array(struct(value, key))) as (v, k) from table1 order by k", planner);
      List<String> written = written(fileSinkFor(analyzer, "default.table2"));
      List<String> sortKeys = sortKeys(sortStep(analyzer));
      // the column list sends k to key and v to value, and ORDER BY k sorts on the column written to key
      assertEquals(planner.name(), 2, written.size());
      assertEquals(planner.name(), sortKeys.get(0), written.get(0));
    }
  }

  @Test
  public void testInsertColumnListWithLateralView() throws Exception {
    for (Planner planner : Planner.values()) {
      SemanticAnalyzer analyzer = analyzeLogical("insert into table2 (value, key) select t.c, key from table1 "
          + "lateral view explode(array(value)) t as c order by key", planner);
      List<String> written = written(fileSinkFor(analyzer, "default.table2"));
      assertEquals(planner.name(), 2, written.size());
      assertEquals(planner.name(), Arrays.asList(written.get(0)), sortKeys(sortStep(analyzer)));
    }
  }
}
