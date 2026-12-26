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
 *
 * <p>Adding a component to a public record changes the signature of its canonical constructor.
 * This class uses a private constructor and a {@link Builder} so that optional fields can be added
 * without breaking source or binary compatibility for existing callers.
 */
@InterfaceStability.Unstable
public final class VendingContext {
  private final UserGroupInformation userGroupInformation;

  private VendingContext(Builder builder) {
    this.userGroupInformation = builder.userGroupInformation;
  }

  /**
   * Creates a builder for the caller requesting storage credentials.
   *
   * @param userGroupInformation the caller's Hadoop identity
   * @return a builder for the caller's vending context
   * @throws NullPointerException if {@code userGroupInformation} is null
   */
  public static Builder builder(UserGroupInformation userGroupInformation) {
    return new Builder(userGroupInformation);
  }

  /**
   * Returns the Hadoop identity supplied to {@link #builder(UserGroupInformation)}.
   *
   * @return the caller's user and group information
   */
  public UserGroupInformation userGroupInformation() {
    return userGroupInformation;
  }

  /**
   * Compares caller identities using {@link UserGroupInformation#equals(Object)}.
   *
   * @param o the object to compare with this context
   * @return {@code true} if the other object is a vending context with the same Hadoop subject
   */
  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    VendingContext that = (VendingContext) o;
    return Objects.equals(userGroupInformation, that.userGroupInformation);
  }

  /**
   * Returns the hash code of the caller's Hadoop identity.
   *
   * @return the hash code for this context
   */
  @Override
  public int hashCode() {
    return Objects.hashCode(userGroupInformation);
  }

  /**
   * Builds a {@link VendingContext} for a caller.
   */
  public static final class Builder {
    private final UserGroupInformation userGroupInformation;

    private Builder(UserGroupInformation userGroupInformation) {
      this.userGroupInformation = Objects.requireNonNull(userGroupInformation, "userGroupInformation");
    }

    /**
     * Creates a vending context from this builder.
     *
     * @return a new context for the caller
     */
    public VendingContext build() {
      return new VendingContext(this);
    }
  }
}
