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
package org.apache.hadoop.hive.llap.registry.impl;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.api.ACLProvider;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.apache.curator.utils.CloseableUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.llap.registry.LlapServiceInstance;
import org.apache.hadoop.hive.registry.ClusterNotReadyException;
import org.apache.hadoop.hive.registry.ServiceInstanceSet;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static java.lang.Integer.parseInt;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestLlapZookeeperRegistryImpl {

  private HiveConf hiveConf = new HiveConf();

  private LlapZookeeperRegistryImpl registry;

  private CuratorFramework curatorFramework;
  private TestingServer server;
  private final static String NAMESPACE_PREFIX = "llap-";

  @Before
  public void setUp() throws Exception {
    hiveConf.set(HiveConf.ConfVars.HIVE_ZOOKEEPER_QUORUM.varname, "localhost");
    registry = new LlapZookeeperRegistryImpl("TestLlapZookeeperRegistryImpl", hiveConf);

    server = new TestingServer();
    server.start();

    curatorFramework = CuratorFrameworkFactory.
            builder().
            connectString(server.getConnectString()).
            sessionTimeoutMs(1000).
            retryPolicy(new RetryOneTime(1000)).
            build();
    curatorFramework.start();

    trySetMock(registry, "zooKeeperClient", curatorFramework);

  }

  @After
  public void tearDown() throws IOException {
    curatorFramework.close();
    server.stop();
  }

  @Test
  public void testRegister() throws Exception {
    // Given
    int expectedExecutorCount = HiveConf.getIntVar(hiveConf, HiveConf.ConfVars.LLAP_DAEMON_NUM_EXECUTORS);
    int expectedQueueSize = HiveConf.getIntVar(hiveConf, HiveConf.ConfVars.LLAP_DAEMON_TASK_SCHEDULER_WAIT_QUEUE_SIZE);

    // When
    registry.register();
    ServiceInstanceSet<LlapServiceInstance> serviceInstanceSet =
        registry.getInstances("LLAP", 1000);

    // Then
    Collection<LlapServiceInstance> llaps = serviceInstanceSet.getAll();
    assertEquals(1, llaps.size());
    LlapServiceInstance serviceInstance = llaps.iterator().next();
    Map<String, String> attributes = serviceInstance.getProperties();

    assertEquals(expectedQueueSize,
        parseInt(attributes.get(LlapRegistryService.LLAP_DAEMON_TASK_SCHEDULER_ENABLED_WAIT_QUEUE_SIZE)));
    assertEquals(expectedExecutorCount,
        parseInt(attributes.get(LlapRegistryService.LLAP_DAEMON_NUM_ENABLED_EXECUTORS)));
  }

  @Test
  public void testRetryOnInvalidACLException() throws Exception {
    // Given
    LlapZookeeperRegistryImpl underTest =
            new LlapZookeeperRegistryImpl("ClientRegistryRetryTest", hiveConf);

    ACLProvider aclProvider = mock(ACLProvider.class);
    ACL allowAll = new ACL(ZooDefs.Perms.ALL, ZooDefs.Ids.ANYONE_ID_UNSAFE);
    when(aclProvider.getAclForPath(any()))
            .thenReturn(Collections.emptyList()) // causes InvalidACLException
            .thenReturn(Collections.singletonList(allowAll)); // allow all

    CuratorFramework curatorFrameworkWithAclProvider = CuratorFrameworkFactory
            .builder()
            .connectString(server.getConnectString())
            .sessionTimeoutMs(10000)
            .retryPolicy(new RetryOneTime(1000))
            .aclProvider(aclProvider)
            .build();

    try {
      trySetMock(underTest, "zooKeeperClient", curatorFrameworkWithAclProvider);
      underTest.start();

      // When
      ServiceInstanceSet<LlapServiceInstance> serviceInstanceSet =
              underTest.getInstances("LLAP", 10000);

      // Then
      Collection<LlapServiceInstance> llaps = serviceInstanceSet.getAll();
      assertEquals(0, llaps.size());
      verify(aclProvider, atLeast(2)).getAclForPath(any());
    } finally {
      CloseableUtils.closeQuietly(curatorFrameworkWithAclProvider);
    }
  }

  @Test
  public void testClusterNotReadyExceptionOnImmediateTimeoutWithSecureAcl() throws Exception {
    // Given
    LlapZookeeperRegistryImpl underTest =
            new LlapZookeeperRegistryImpl("ClientRegistryClusterNotReadyTest", hiveConf);

    ACLProvider aclProvider = mock(ACLProvider.class);
    List<ACL> secureAcls = new ArrayList<>();
    secureAcls.addAll(ZooDefs.Ids.READ_ACL_UNSAFE); // Read all to the world
    secureAcls.addAll(ZooDefs.Ids.CREATOR_ALL_ACL); // Create/Delete/Write/Admin to creator
    when(aclProvider.getAclForPath(any())).thenReturn(secureAcls);
    CuratorFramework curatorFrameworkWithAclProvider = CuratorFrameworkFactory
            .builder()
            .connectString(server.getConnectString())
            .sessionTimeoutMs(10000)
            .retryPolicy(new RetryOneTime(1000))
            .aclProvider(aclProvider)
            .build();

    try {
      trySetMock(underTest, "zooKeeperClient", curatorFrameworkWithAclProvider);
      underTest.start();

      // When - Then
      assertThrows(ClusterNotReadyException.class,
              () -> underTest.getInstances("LLAP", 0));
    } finally {
      CloseableUtils.closeQuietly(curatorFrameworkWithAclProvider);
    }
  }

  @Test
  public void testClusterNotReadyExceptionAfterRetriesWithSecureAcl() throws Exception {
    // Given
    AtomicLong nanoTime = new AtomicLong();
    LlapZookeeperRegistryImpl underTest =
            new LlapZookeeperRegistryImpl("ClientRegistryRetryTimeoutTest", hiveConf) {
              @Override
              protected long getNanoTime() {
                return nanoTime.get();
              }
            };

    ACLProvider aclProvider = mock(ACLProvider.class);
    List<ACL> secureAcls = new ArrayList<>();
    secureAcls.addAll(ZooDefs.Ids.READ_ACL_UNSAFE);
    secureAcls.addAll(ZooDefs.Ids.CREATOR_ALL_ACL);
    // Each attempt asks for the ACL once, then fails with InvalidACLException.
    // It takes 40ms on the test's clock, however long it really takes on this host.
    when(aclProvider.getAclForPath(any())).thenAnswer(invocation -> {
      nanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(40));
      return secureAcls;
    });
    CuratorFramework curatorFrameworkWithAclProvider = CuratorFrameworkFactory
            .builder()
            .connectString(server.getConnectString())
            .sessionTimeoutMs(10000)
            .retryPolicy(new RetryOneTime(1000))
            .aclProvider(aclProvider)
            .build();

    try {
      trySetMock(underTest, "zooKeeperClient", curatorFrameworkWithAclProvider);
      underTest.start();

      // When - Then: attempts at 40ms and 80ms are retried, the one at 120ms exhausts the 100ms timeout
      assertThrows(ClusterNotReadyException.class,
              () -> underTest.getInstances("LLAP", 100));
      verify(aclProvider, times(3)).getAclForPath(any());
    } finally {
      CloseableUtils.closeQuietly(curatorFrameworkWithAclProvider);
    }
  }

  @Test
  public void testUpdate() throws Exception {
    // Given
    String expectedExecutorCount = "2";
    String expectedQueueSize = "20";
    Map<String, String> capacityValues = new HashMap<>(2);
    capacityValues.put(LlapRegistryService.LLAP_DAEMON_NUM_ENABLED_EXECUTORS, expectedExecutorCount);
    capacityValues.put(LlapRegistryService.LLAP_DAEMON_TASK_SCHEDULER_ENABLED_WAIT_QUEUE_SIZE, expectedQueueSize);

    // When
    registry.register();
    registry.updateRegistration(capacityValues.entrySet());
    ServiceInstanceSet<LlapServiceInstance> serviceInstanceSet =
            registry.getInstances("LLAP", 1000);

    // Then
    Collection<LlapServiceInstance> llaps = serviceInstanceSet.getAll();
    assertEquals(1, llaps.size());
    LlapServiceInstance serviceInstance = llaps.iterator().next();
    Map<String, String> attributes = serviceInstance.getProperties();

    assertEquals(expectedQueueSize,
            attributes.get(LlapRegistryService.LLAP_DAEMON_TASK_SCHEDULER_ENABLED_WAIT_QUEUE_SIZE));
    assertEquals(expectedExecutorCount,
            attributes.get(LlapRegistryService.LLAP_DAEMON_NUM_ENABLED_EXECUTORS));
  }

  @Test
  public void testPersistentNodePath() {
    String llapRootNameSpace = "/" + LlapZookeeperRegistryImpl.getRootNamespace(hiveConf,
        HiveConf.getVar(hiveConf, HiveConf.ConfVars.LLAP_ZK_REGISTRY_NAMESPACE), NAMESPACE_PREFIX);
    String persistentNodeName = "/pnode0";

    Assert.assertEquals(llapRootNameSpace + "/user-" + System.getProperty("user.name") + persistentNodeName,
        registry.getPersistentNodePath());
  }

  static <T> void trySetMock(Object o, String field, T value) {
    try {
      Field fieldToChange = Arrays.stream(FieldUtils.getAllFields(o.getClass()))
              .filter(f -> f.getName().equals(field))
              .findFirst()
              .orElseThrow(NoSuchFieldException::new);

      fieldToChange.setAccessible(true);

      fieldToChange.set(o, value);
    } catch (NoSuchFieldException | IllegalAccessException e) {
      throw new RuntimeException("Mocking is only supported, if only one field is assignable from the given class.");
    }
  }
}
