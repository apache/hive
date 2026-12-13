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

package org.apache.hadoop.hive.metastore.credential;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.annotation.MetastoreUnitTest;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.mockito.Mockito;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;

@Category(MetastoreUnitTest.class)
public class TestCachedVendedCredentialProvider {
  @Test
  public void testSupportsDelegatesToWrappedProvider() {
    var request = new StorageAccessRequest(
        new Path("s3://bucket-a/warehouse/table"),
        EnumSet.of(StorageOperation.READ));
    var delegate = Mockito.mock(VendedCredentialProvider.class);
    Mockito.when(delegate.supports(request)).thenReturn(true);
    var provider = new CachedVendedCredentialProvider(
        delegate,
        100,
        Duration.ofMinutes(30),
        Clock.systemUTC());

    Assert.assertTrue(provider.supports(request));
    Mockito.verify(delegate).supports(request);
  }

  @Test
  public void testVendReusesCredentialsForProviderCacheIdentity() {
    var now = Instant.parse("2026-04-26T12:00:00Z");
    var path = new Path("s3://bucket-a/warehouse/table");
    var request = new StorageAccessRequest(path, EnumSet.of(StorageOperation.READ));
    var requests = List.of(request);
    var response = List.of(new VendedStorageCredential(path, Map.of("token", "first"),
        now.plus(Duration.ofMinutes(20))));
    var context = VendingContext.builder(UserGroupInformation.createRemoteUser("alice")).build();
    var nextContext = VendingContext.builder(UserGroupInformation.createRemoteUser("alice")).build();
    var delegate = Mockito.mock(VendedCredentialProvider.class);
    Mockito.when(delegate.cacheIdentity(context)).thenReturn("alice");
    Mockito.when(delegate.cacheIdentity(nextContext)).thenReturn("alice");
    Mockito.when(delegate.vend(context, requests)).thenReturn(response);
    var provider = new CachedVendedCredentialProvider(
        delegate,
        100,
        Duration.ofMinutes(30),
        Clock.fixed(now, ZoneOffset.UTC));

    Assert.assertSame(response, provider.vend(context, requests));
    Assert.assertSame(response, provider.vend(nextContext, requests));
    Mockito.verify(delegate).vend(context, requests);
  }

  @Test
  public void testVendWithDifferentSubjects() {
    var path = new Path("s3://bucket-a/warehouse/table");
    var requests = List.of(new StorageAccessRequest(path, EnumSet.of(StorageOperation.READ)));
    var alice = VendingContext.builder(UserGroupInformation.createProxyUser("alice",
        UserGroupInformation.createRemoteUser("first-service"))).build();
    var otherAlice = VendingContext.builder(UserGroupInformation.createProxyUser("alice",
        UserGroupInformation.createRemoteUser("second-service"))).build();
    var expiry = Instant.now().plus(Duration.ofMinutes(20));
    var first = List.of(new VendedStorageCredential(path, Map.of("token", "first"), expiry));
    var second = List.of(new VendedStorageCredential(path, Map.of("token", "second"), expiry));
    var delegate = Mockito.mock(VendedCredentialProvider.class, Mockito.CALLS_REAL_METHODS);
    Mockito.when(delegate.vend(alice, requests)).thenReturn(first);
    Mockito.when(delegate.vend(otherAlice, requests)).thenReturn(second);
    var provider = new CachedVendedCredentialProvider(delegate, 100, Duration.ofMinutes(30), Clock.systemUTC());

    Assert.assertSame(first, provider.vend(alice, requests));
    Assert.assertSame(second, provider.vend(otherAlice, requests));
  }
}
