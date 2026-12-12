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
package org.apache.hadoop.hive.ql.metadata;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.DropDatabaseRequest;
import org.apache.hadoop.hive.ql.ddl.database.drop.DropDatabaseDesc;
import org.apache.hadoop.hive.ql.lockmgr.HiveTxnManager;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies the client-side shape of DropDatabaseRequest emitted by
 * {@link Hive#dropDatabase(DropDatabaseDesc)}: don't flip the thrift isSet bit on txnId when
 * the session has no open transaction. HookEnabledMetaStoreClient treats isSetTxnId() as an
 * "ACID drop" and routes the request down a soft-delete-shaped path; this guard is a
 * defence-in-depth complement to the per-table gate in HookEnabledMetaStoreClient.
 */
public class TestHiveDropDatabase {

  private HiveConf conf;
  private Hive hm;
  private IMetaStoreClient msc;

  @Before
  public void setUp() throws Exception {
    conf = new HiveConf(TestHiveDropDatabase.class);
    // This test never runs a query, so skip opening a Tez session on SessionState.start
    // (otherwise it fails with "Could not find any valid location to place the jars").
    conf.setBoolVar(HiveConf.ConfVars.HIVE_CLI_TEZ_INITIALIZE_SESSION, false);
    SessionState.start(conf);
    hm = Hive.get(conf);
    msc = mock(IMetaStoreClient.class);
    hm.setMSC(msc);
  }

  @After
  public void tearDown() throws Exception {
    Hive.closeCurrent();
    SessionState ss = SessionState.get();
    if (ss != null) {
      ss.close();
    }
  }

  @Test
  public void noOpenTxnDoesNotFlipIsSetTxnId() throws Exception {
    // Default SessionState TxnMgr returns 0; Hive.dropDatabase must skip setTxnId entirely so the
    // server-bound request's isSetTxnId() is false, which keeps the per-table cascade path on a
    // plain non-ACID shape.
    hm.dropDatabase(new DropDatabaseDesc("hive", "db_without_txn", true, true, true));

    DropDatabaseRequest req = capture();
    assertFalse("isSetTxnId must be false when no open txn", req.isSetTxnId());
    assertFalse("softDelete must default to false when lockless-reads is off", req.isSoftDelete());
    assertTrue(req.isCascade());
    assertEquals("db_without_txn", req.getName());
  }

  @Test
  public void realTxnIdIsForwarded() throws Exception {
    HiveTxnManager mgr = mock(HiveTxnManager.class);
    when(mgr.getCurrentTxnId()).thenReturn(1234L);
    SessionState.get().setTxnMgr(mgr);

    hm.dropDatabase(new DropDatabaseDesc("hive", "db_with_txn", true, true, true));

    DropDatabaseRequest req = capture();
    assertTrue("isSetTxnId must be true for an open txn", req.isSetTxnId());
    assertEquals(1234L, req.getTxnId());
  }

  @Test
  public void locklessReadsSetsSoftDelete() throws Exception {
    conf.setBoolVar(ConfVars.HIVE_ACID_LOCKLESS_READS_ENABLED, true);

    hm.dropDatabase(new DropDatabaseDesc("hive", "db_lockless", true, true, true));

    DropDatabaseRequest req = capture();
    assertTrue("softDelete must be set when lockless-reads is enabled", req.isSoftDelete());
  }

  private DropDatabaseRequest capture() throws Exception {
    ArgumentCaptor<DropDatabaseRequest> cap = ArgumentCaptor.forClass(DropDatabaseRequest.class);
    verify(msc).dropDatabase(cap.capture());
    return cap.getValue();
  }
}
