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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConfForTest;
import org.apache.hadoop.hive.metastore.CatalogUtil;
import org.apache.hadoop.hive.metastore.api.Catalog;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.ql.Context;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.hooks.Entity;
import org.apache.hadoop.hive.ql.hooks.WriteEntity;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.security.authorization.plugin.sqlstd.SQLStdConfOnlyAuthorizerFactory;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests that explicitly qualified catalog names survive semantic analysis and query rewriting.
 */
public class TestCatalogNamePropagation {
  private static HiveConf conf;
  private static QueryState queryState;
  private static SessionState sessionState;

  @BeforeClass
  public static void beforeClass() throws Exception {
    conf = new HiveConfForTest(TestCatalogNamePropagation.class);
    conf.set(HiveConf.ConfVars.HIVE_AUTHORIZATION_ENABLED.varname, "false");
    conf.set(HiveConf.ConfVars.HIVE_AUTHORIZATION_MANAGER.varname,
        SQLStdConfOnlyAuthorizerFactory.class.getCanonicalName());
    sessionState = SessionState.start(conf);
    sessionState.setCurrentCatalog("hive");
    sessionState.setCurrentDatabase("default");
    queryState = new QueryState.Builder().withHiveConf(conf).build();

    Hive hive = Hive.get(conf);
    Catalog jdbcCatalog = new Catalog("mysql_cat", "");
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogUtil.TYPE, CatalogUtil.CatalogType.JDBC.getValue());
    properties.put(CatalogUtil.JDBC_DATABASE_TYPE, "MYSQL");
    properties.put(CatalogUtil.JDBC_URL, "jdbc:mysql://localhost:3306");
    properties.put(CatalogUtil.JDBC_DRIVER_CLASS, "com.mysql.cj.jdbc.Driver");
    jdbcCatalog.setParameters(properties);
    hive.createCatalog(jdbcCatalog, true);

    Database testDb = new Database();
    testDb.setName("testdb");
    testDb.setCatalogName("hive");
    hive.createDatabase(testDb, true);

    Table existingTable = new Table("testdb", "existing_table");
    existingTable.setCatalogName("hive");
    existingTable.setFields(List.of(new FieldSchema("id", "int", null)));
    hive.createTable(existingTable, true);

    Table insertTable = new Table("testdb", "test");
    insertTable.setCatalogName("hive");
    insertTable.setFields(List.of(new FieldSchema("id", "int", null)));
    hive.createTable(insertTable, true);
  }

  @Before
  public void before() {
    sessionState.setCurrentCatalog("hive");
    sessionState.setCurrentDatabase("default");
  }

  @After
  public void after() {
    sessionState.setCurrentCatalog("hive");
    sessionState.setCurrentDatabase("default");
  }

  @AfterClass
  public static void afterClass() throws Exception {
    if (sessionState != null) {
      sessionState.close();
    }
  }

  private static ASTNode parse(String sql) throws Exception {
    return ParseUtils.parse(sql, new Context(conf));
  }

  private static QueryState newRegisteredQueryState() {
    return newRegisteredQueryState(new HiveConf(conf, TestCatalogNamePropagation.class));
  }

  private static QueryState newRegisteredQueryState(HiveConf queryConf) {
    String queryId = "test-" + UUID.randomUUID();
    queryConf.setVar(HiveConf.ConfVars.HIVE_QUERY_ID, queryId);
    QueryState queryState = new QueryState.Builder().withHiveConf(queryConf).build();
    sessionState.addQueryState(queryId, queryState);
    return queryState;
  }

  private static ASTNode findFirst(ASTNode node, int tokenType) {
    if (node.getType() == tokenType) {
      return node;
    }
    if (node.getChildren() != null) {
      for (Object child : node.getChildren()) {
        ASTNode found = findFirst((ASTNode) child, tokenType);
        if (found != null) {
          return found;
        }
      }
    }
    return null;
  }

  @Test
  public void testThreePartNameKeepsCatalog() throws Exception {
    ASTNode tableNameNode = findFirst(parse("DESC mysql_cat.testdb.example_table"), HiveParser.TOK_TABNAME);
    TableName tableName = BaseSemanticAnalyzer.getQualifiedTableName(tableNameNode);
    assertEquals("mysql_cat", tableName.getCat());
    assertEquals("testdb", tableName.getDb());
    assertEquals("example_table", tableName.getTable());
    assertNull(tableName.getTableMetaRef());
  }

  @Test
  public void testThreePartMetaRefIsNotTreatedAsCatalog() throws Exception {
    ASTNode tableNameNode = findFirst(parse("DESC testdb.example_table.branch_x"), HiveParser.TOK_TABNAME);
    TableName tableName = BaseSemanticAnalyzer.getQualifiedTableName(tableNameNode);
    assertNull(tableName.getCat());
    assertEquals("testdb", tableName.getDb());
    assertEquals("example_table", tableName.getTable());
    assertEquals("branch_x", tableName.getTableMetaRef());
  }

  @Test
  public void testThreePartIcebergMetadataTableIsNotTreatedAsCatalog() throws Exception {
    ASTNode tableNameNode = findFirst(parse("DESC default.ice_ts_4.FILES"), HiveParser.TOK_TABNAME);
    TableName tableName = BaseSemanticAnalyzer.getQualifiedTableName(tableNameNode);
    assertNull(tableName.getCat());
    assertEquals("default", tableName.getDb());
    assertEquals("ice_ts_4", tableName.getTable());
    assertEquals("FILES", tableName.getTableMetaRef());

    TableName parsed = HiveTableName.withNoDefault("default.ice_ts_4.SNAPSHOTS");
    assertNull(parsed.getCat());
    assertEquals("default", parsed.getDb());
    assertEquals("ice_ts_4", parsed.getTable());
    assertEquals("SNAPSHOTS", parsed.getTableMetaRef());
  }

  @Test
  public void testFourPartCatalogMetadataTable() throws Exception {
    ASTNode tableNameNode = findFirst(parse(
        "DESC mysql_cat.testdb.example_table.FILES"), HiveParser.TOK_TABNAME);
    TableName tableName = BaseSemanticAnalyzer.getQualifiedTableName(tableNameNode);
    assertEquals("mysql_cat", tableName.getCat());
    assertEquals("testdb", tableName.getDb());
    assertEquals("example_table", tableName.getTable());
    assertEquals("FILES", tableName.getTableMetaRef());

    TableName parsed = HiveTableName.withNoDefault("mysql_cat.testdb.example_table.branch_x");
    assertEquals("mysql_cat", parsed.getCat());
    assertEquals("testdb", parsed.getDb());
    assertEquals("example_table", parsed.getTable());
    assertEquals("branch_x", parsed.getTableMetaRef());
  }

  @Test
  public void testUnqualifiedTableNameKeepsMetadataTableAlias() throws Exception {
    ASTNode threePart = findFirst(parse("DESC default.ice_ts_4.FILES"), HiveParser.TOK_TABNAME);
    assertEquals("ice_ts_4.FILES", BaseSemanticAnalyzer.getUnescapedUnqualifiedTableName(threePart));

    ASTNode fourPart = findFirst(parse("DESC hive.default.ice_ts_4.FILES"), HiveParser.TOK_TABNAME);
    assertEquals("ice_ts_4.FILES", BaseSemanticAnalyzer.getUnescapedUnqualifiedTableName(fourPart));
  }

  @Test
  public void testFullTableNameForRewrittenSQLKeepsExplicitCatalog() throws Exception {
    ExposedAnalyzer analyzer = new ExposedAnalyzer(queryState);
    assertEquals("`mysql_cat`.`testdb`.`example_table`",
        analyzer.exposedFullTableNameForSQL(parse("DESC mysql_cat.testdb.example_table")));
    assertEquals("`testdb`.`example_table`",
        analyzer.exposedFullTableNameForSQL(parse("DESC testdb.example_table")));
    assertEquals("`testdb`.`example_table`.`branch_x`",
        analyzer.exposedFullTableNameForSQL(parse("DESC testdb.example_table.branch_x")));
    assertEquals("`default`.`ice_ts_4`.`FILES`",
        analyzer.exposedFullTableNameForSQL(parse("DESC default.ice_ts_4.FILES")));
    assertEquals("`mysql_cat`.`testdb`.`example_table`.`FILES`",
        analyzer.exposedFullTableNameForSQL(parse("DESC mysql_cat.testdb.example_table.FILES")));
    assertEquals("`mysql_cat`.`testdb`.`example_table`.`branch_x`",
        analyzer.exposedFullTableNameForSQL(parse("DESC mysql_cat.testdb.example_table.branch_x")));
  }

  @Test
  public void testColumnStatsRewrittenQueryKeepsExplicitCatalog() {
    Table table = new Table("testdb", "example_table");
    table.setCatalogName("mysql_cat");
    table.setFields(java.util.List.of(new FieldSchema("age", "int", null)));
    assertEquals("`mysql_cat`.`testdb`.`example_table`",
        ColumnStatsSemanticAnalyzer.getRewrittenSourceTableName(table, conf));

    // Do not add the session catalog when the table is already in it.
    table.setCatalogName("hive");
    assertEquals("`testdb`.`example_table`",
        ColumnStatsSemanticAnalyzer.getRewrittenSourceTableName(table, conf));
  }

  @Test
  public void testHiveTableNameOfTableKeepsCatalog() throws Exception {
    Table table = new Table("testdb", "example_table");
    table.setCatalogName("mysql_cat");
    assertEquals("mysql_cat", HiveTableName.of(table).getCat());
  }

  @Test
  public void testCreateTableInExplicitHiveCatalogWhenSessionCatalogIsJdbc() throws Exception {
    sessionState.setCurrentCatalog("mysql_cat");
    sessionState.setCurrentDatabase("default");
    try {
      ASTNode ast = parse("CREATE TABLE hive.testdb.test (id INT)");
      QueryState createQueryState = newRegisteredQueryState();
      BaseSemanticAnalyzer analyzer = SemanticAnalyzerFactory.get(createQueryState, ast);

      analyzer.analyze(ast, new Context(conf));

      assertTrue("CREATE TABLE should target the explicitly named hive catalog",
          analyzer.getOutputs().stream()
              .filter(output -> output.getTyp() == Entity.Type.TABLE)
              .map(WriteEntity::getT)
              .anyMatch(table -> "hive".equals(table.getCatName())
                  && "testdb".equals(table.getDbName())
                  && "test".equals(table.getTableName())));
    } finally {
      sessionState.setCurrentCatalog("hive");
      sessionState.setCurrentDatabase("default");
    }
  }

  @Test
  public void testInsertIntoExplicitHiveTableWithAutogatherWhenSessionCatalogIsJdbc() throws Exception {
    assertWriteTargetsHive("INSERT INTO hive.testdb.test VALUES (12)");
  }

  @Test
  public void testInsertOverwriteExplicitHiveTableWithAutogatherWhenSessionCatalogIsJdbc() throws Exception {
    assertWriteTargetsHive("INSERT OVERWRITE TABLE hive.testdb.test VALUES (12)");
  }

  private static void assertWriteTargetsHive(String sql) throws Exception {
    HiveConf queryConf = new HiveConf(conf, TestCatalogNamePropagation.class);
    queryConf.setBoolVar(HiveConf.ConfVars.HIVE_STATS_AUTOGATHER, true);
    queryConf.setBoolVar(HiveConf.ConfVars.HIVE_STATS_COL_AUTOGATHER, true);
    sessionState.setCurrentCatalog("mysql_cat");
    sessionState.setCurrentDatabase("default");
    QueryState queryState = newRegisteredQueryState(queryConf);
    ASTNode ast = parse(sql);
    BaseSemanticAnalyzer analyzer = SemanticAnalyzerFactory.get(queryState, ast);

    analyzer.analyze(ast, new Context(queryConf));

    assertTrue(sql + " should target the explicitly named hive catalog",
        analyzer.getOutputs().stream()
            .filter(output -> output.getTyp() == Entity.Type.TABLE)
            .map(WriteEntity::getT)
            .anyMatch(table -> "hive".equals(table.getCatName())
                && "testdb".equals(table.getDbName())
                && "test".equals(table.getTableName())));
  }

  @Test
  public void testCreateTableIfNotExistsInExplicitHiveCatalogWhenSessionCatalogIsJdbc() throws Exception {
    sessionState.setCurrentCatalog("mysql_cat");
    ASTNode ast = parse("CREATE TABLE IF NOT EXISTS hive.testdb.existing_table (id INT)");
    QueryState createQueryState = newRegisteredQueryState();
    BaseSemanticAnalyzer analyzer = SemanticAnalyzerFactory.get(createQueryState, ast);

    analyzer.analyze(ast, new Context(conf));
  }

  @Test
  public void testNoOpDatabaseDdlInExplicitHiveCatalogWhenSessionCatalogIsJdbc() throws Exception {
    sessionState.setCurrentCatalog("mysql_cat");
    for (String sql : List.of("CREATE DATABASE IF NOT EXISTS hive.testdb",
        "DROP DATABASE IF EXISTS hive.nonexistent_db")) {
      ASTNode ast = parse(sql);
      QueryState queryState = newRegisteredQueryState();
      SemanticAnalyzerFactory.get(queryState, ast).analyze(ast, new Context(conf));
    }
  }

  @Test
  public void testCreateDatabaseInExplicitJdbcCatalogIsRejected() throws Exception {
    ASTNode ast = parse("CREATE DATABASE mysql_cat.testdb");
    QueryState queryState = newRegisteredQueryState();
    BaseSemanticAnalyzer analyzer = SemanticAnalyzerFactory.get(queryState, ast);

    SemanticException exception = assertThrows(SemanticException.class,
        () -> analyzer.analyze(ast, new Context(conf)));
    assertEquals("Catalog mysql_cat is a jdbc catalog and is read-only", exception.getMessage());
  }

  @Test
  public void testCreateTableInCurrentJdbcCatalogIsRejected() throws Exception {
    sessionState.setCurrentCatalog("mysql_cat");
    sessionState.setCurrentDatabase("default");
    try {
      ASTNode ast = parse("CREATE TABLE testdb.test (id INT)");
      QueryState createQueryState = newRegisteredQueryState();
      BaseSemanticAnalyzer analyzer = SemanticAnalyzerFactory.get(createQueryState, ast);

      SemanticException exception = assertThrows(SemanticException.class,
          () -> analyzer.analyze(ast, new Context(conf)));
      assertEquals("Catalog mysql_cat is a jdbc catalog and is read-only", exception.getMessage());
    } finally {
      sessionState.setCurrentCatalog("hive");
      sessionState.setCurrentDatabase("default");
    }
  }

  @Test
  public void testCreateTableInExplicitJdbcCatalogIsRejected() throws Exception {
    sessionState.setCurrentCatalog("hive");
    sessionState.setCurrentDatabase("default");
    ASTNode ast = parse("CREATE TABLE mysql_cat.testdb.test (id INT)");
    QueryState createQueryState = newRegisteredQueryState();
    BaseSemanticAnalyzer analyzer = SemanticAnalyzerFactory.get(createQueryState, ast);

    SemanticException exception = assertThrows(SemanticException.class,
        () -> analyzer.analyze(ast, new Context(conf)));
    assertEquals("Catalog mysql_cat is a jdbc catalog and is read-only", exception.getMessage());
  }

  private static final class ExposedAnalyzer extends BaseSemanticAnalyzer {
    private ExposedAnalyzer(QueryState queryState) throws SemanticException {
      super(queryState);
    }

    @Override
    public void analyzeInternal(ASTNode root) {
      throw new UnsupportedOperationException();
    }

    private String exposedFullTableNameForSQL(ASTNode statement) throws SemanticException {
      ASTNode tableNameNode = findFirst(statement, HiveParser.TOK_TABNAME);
      return getFullTableNameForSQL(tableNameNode);
    }
  }
}
