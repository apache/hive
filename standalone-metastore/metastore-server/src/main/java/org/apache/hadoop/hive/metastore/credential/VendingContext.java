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
import org.apache.hadoop.security.UserGroupInformation;

import java.util.Objects;

/**
 * Caller information available to a credential-vending provider.
 */
@InterfaceStability.Unstable
public final class VendingContext {
  private final UserGroupInformation userGroupInformation;

  private VendingContext(Builder builder) {
    this.userGroupInformation = builder.userGroupInformation;
  }

  /**
   * @param userGroupInformation the Hadoop identity of the caller requesting storage credentials
   * @return a builder for the caller's vending context
   */
  public static Builder builder(UserGroupInformation userGroupInformation) {
    return new Builder(userGroupInformation);
  }

  public UserGroupInformation userGroupInformation() {
    return userGroupInformation;
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof VendingContext context && userGroupInformation.equals(context.userGroupInformation);
  }

  @Override
  public int hashCode() {
    return userGroupInformation.hashCode();
  }

  @Override
  public String toString() {
    return "VendingContext[userGroupInformation=" + userGroupInformation + "]";
  }

  public static final class Builder {
    private final UserGroupInformation userGroupInformation;

    private Builder(UserGroupInformation userGroupInformation) {
      this.userGroupInformation = Objects.requireNonNull(userGroupInformation, "userGroupInformation");
    }

    public VendingContext build() {
      return new VendingContext(this);
    }
  }
}
