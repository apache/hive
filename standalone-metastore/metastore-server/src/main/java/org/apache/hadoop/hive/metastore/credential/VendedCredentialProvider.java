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

import org.apache.hadoop.classification.InterfaceStability;

import java.util.List;
import java.util.Optional;

/**
 * A credential-vending service.
 */
@InterfaceStability.Unstable
public interface VendedCredentialProvider {
  /**
   * Checks whether this provider is responsible for the given access request.
   *
   * <p>If this method returns false, the next configured provider is tried. If no provider supports the request, no
   * credentials are vended for it, which is not an error.
   *
   * @param request the access request
   * @return true if this provider supports the given access request
   */
  boolean supports(StorageAccessRequest request);

  /**
   * Vends credentials for the given access. This provider must support all the given requests.
   *
   * <p>Implementations must throw an exception if they fail to vend credentials. They must not return an empty list in
   * that case because callers cannot distinguish it from an unsupported request, and the empty result can be cached.
   *
   * @param context the caller context
   * @param accessRequests the vending requests
   * @return a list of vended credentials that covers all the given requests
   * @throws RuntimeException if this provider fails to vend credentials
   */
  List<VendedStorageCredential> vend(VendingContext context, List<StorageAccessRequest> accessRequests);

  /**
   * Returns the key under which the result of {@link #vend(VendingContext, List)} can be cached.
   *
   * <p>The key must be immutable, implement {@code equals} and {@code hashCode}, and cover every attribute of the
   * context and the access requests that affects the vended credentials. Otherwise, credentials vended for one caller
   * can be served to another. Keys are never shared between configured providers, so the key does not need to include
   * the provider's own configuration.
   *
   * <p>By default, this method returns an empty value and the credentials are never cached, even if a cache is
   * configured for this provider.
   *
   * <p>A provider that wraps another provider should override this method and derive its key from the delegate's key,
   * adding any attribute of its own that affects the result. Otherwise, its credentials are never cached because the
   * cache wraps the configured provider, not its delegate.
   *
   * @param context the caller context
   * @param accessRequests the vending requests
   * @return the cache key, or empty if the credentials must not be cached
   */
  default Optional<Object> cacheKey(VendingContext context, List<StorageAccessRequest> accessRequests) {
    return Optional.empty();
  }
}
