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

import java.util.Objects;
import java.util.Set;

/**
 * An object containing requested access to the given path.
 *
 * @param location a file or directory path. It must be an absolute path
 * @param operations allowed operations. The given set is copied so that this request is immutable
 */
public record StorageAccessRequest(Path location, Set<StorageOperation> operations) {
  public StorageAccessRequest {
    if (!Objects.requireNonNull(location).isAbsolute()) {
      throw new IllegalArgumentException("Location must be absolute. Got: %s".formatted(location));
    }
    if (Objects.requireNonNull(operations).isEmpty()) {
      throw new IllegalArgumentException("Allowed operations cannot be empty");
    }
    operations = Set.copyOf(operations);
  }
}
