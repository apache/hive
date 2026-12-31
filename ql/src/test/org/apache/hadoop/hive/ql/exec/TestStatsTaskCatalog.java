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
package org.apache.hadoop.hive.ql.exec;

import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConfForTest;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.plan.StatsWork;
import org.apache.hadoop.hive.ql.security.authorization.plugin.sqlstd.SQLStdConfOnlyAuthorizerFactory;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Verifies stats tasks resolve the table in the catalog recorded by the write plan.
 */
public class TestStatsTaskCatalog {
  private static SessionState sessionState;
  private static HiveConf conf;

  @BeforeClass
  public static void beforeClass() throws Exception {
    conf = new HiveConfForTest(TestStatsTaskCatalog.class);
    conf.set(HiveConf.ConfVars.HIVE_AUTHORIZATION_ENABLED.varname, "false");
    conf.set(HiveConf.ConfVars.HIVE_AUTHORIZATION_MANAGER.varname,
        SQLStdConfOnlyAuthorizerFactory.class.getCanonicalName());
    sessionState = SessionState.start(conf);
    sessionState.setCurrentCatalog("mysql_cat");
    sessionState.setCurrentDatabase("default");
  }

  @AfterClass
  public static void afterClass() throws Exception {
    if (sessionState != null) {
      sessionState.close();
    }
  }

  @Test
  public void testGetTableUsesTargetCatalog() throws Exception {
    Table target = new Table("testdb", "test");
    target.setCatalogName("hive");
    StatsWork work = new StatsWork(target, conf);
    StatsTask task = new StatsTask();
    task.setWork(work);

    Hive db = mock(Hive.class);
    Table loaded = new Table("testdb", "test");
    loaded.setCatalogName("hive");
    when(db.getTable(eq("hive"), eq("testdb"), eq("test"), isNull(), eq(true))).thenReturn(loaded);

    assertSame(loaded, task.getTable(db));
    verify(db).getTable("hive", "testdb", "test", null, true);
  }
}
