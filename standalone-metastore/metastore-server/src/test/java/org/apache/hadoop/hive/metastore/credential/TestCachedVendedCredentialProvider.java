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
import java.util.Optional;

@Category(MetastoreUnitTest.class)
public class TestCachedVendedCredentialProvider {
  private static VendingContext contextFor(String principal) {
    return VendingContext.builder(UserGroupInformation.createUserForTesting(principal, new String[0])).build();
  }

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
  public void testVendReusesCredentialsForSameKey() {
    var now = Instant.parse("2026-04-26T12:00:00Z");
    var path = new Path("s3://bucket-a/warehouse/table");
    var request = new StorageAccessRequest(path, EnumSet.of(StorageOperation.READ));
    var requests = List.of(request);
    var response = List.of(new VendedStorageCredential(path, Map.of("token", "first"),
        now.plus(Duration.ofMinutes(20))));
    var context = contextFor("alice");
    var nextContext = contextFor("bob");
    var delegate = Mockito.mock(VendedCredentialProvider.class);
    Mockito.when(delegate.cacheKey(context, requests)).thenReturn(Optional.of("key"));
    Mockito.when(delegate.cacheKey(nextContext, requests)).thenReturn(Optional.of("key"));
    Mockito.when(delegate.vend(context, requests)).thenReturn(response);
    var provider = new CachedVendedCredentialProvider(
        delegate,
        100,
        Duration.ofMinutes(30),
        Clock.fixed(now, ZoneOffset.UTC));

    Assert.assertSame(response, provider.vend(context, requests));
    Assert.assertSame(response, provider.vend(nextContext, requests));
    Mockito.verify(delegate).cacheKey(context, requests);
    Mockito.verify(delegate).cacheKey(nextContext, requests);
    Mockito.verify(delegate).vend(context, requests);
    Mockito.verifyNoMoreInteractions(delegate);
  }

  @Test
  public void testVendWithDifferentKeys() {
    var path = new Path("s3://bucket-a/warehouse/table");
    var requests = List.of(new StorageAccessRequest(path, EnumSet.of(StorageOperation.READ)));
    var context = contextFor("alice");
    var nextContext = contextFor("alice");
    var expiry = Instant.now().plus(Duration.ofMinutes(20));
    var first = List.of(new VendedStorageCredential(path, Map.of("token", "first"), expiry));
    var second = List.of(new VendedStorageCredential(path, Map.of("token", "second"), expiry));
    var delegate = Mockito.mock(VendedCredentialProvider.class);
    Mockito.when(delegate.cacheKey(context, requests)).thenReturn(Optional.of("first-key"));
    Mockito.when(delegate.cacheKey(nextContext, requests)).thenReturn(Optional.of("second-key"));
    Mockito.when(delegate.vend(context, requests)).thenReturn(first);
    Mockito.when(delegate.vend(nextContext, requests)).thenReturn(second);
    var provider = new CachedVendedCredentialProvider(delegate, 100, Duration.ofMinutes(30), Clock.systemUTC());

    Assert.assertSame(first, provider.vend(context, requests));
    Assert.assertSame(second, provider.vend(nextContext, requests));
  }

  @Test
  public void testVendDoesNotCacheByDefault() {
    var path = new Path("s3://bucket-a/warehouse/table");
    var requests = List.of(new StorageAccessRequest(path, EnumSet.of(StorageOperation.READ)));
    var context = contextFor("alice");
    var expiry = Instant.now().plus(Duration.ofMinutes(20));
    var first = List.of(new VendedStorageCredential(path, Map.of("token", "first"), expiry));
    var second = List.of(new VendedStorageCredential(path, Map.of("token", "second"), expiry));
    var delegate = Mockito.mock(VendedCredentialProvider.class);
    Mockito.when(delegate.cacheKey(context, requests)).thenCallRealMethod();
    Mockito.when(delegate.vend(context, requests)).thenReturn(first, second);
    var provider = new CachedVendedCredentialProvider(delegate, 100, Duration.ofMinutes(30), Clock.systemUTC());

    Assert.assertSame(first, provider.vend(context, requests));
    Assert.assertSame(second, provider.vend(context, requests));
  }
}
