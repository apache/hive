/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iceberg.mr.hive.writer;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestBoundedPreloader {

  private static List<Integer> keys(int count) {
    return IntStream.range(0, count).boxed().toList();
  }

  @Test
  public void theValuesAreLoadedAheadInTheExpectedOrderAtMostTwoPerThread() {
    AtomicInteger loads = new AtomicInteger();
    Function<Integer, String> load = key -> {
      loads.incrementAndGet();
      return "v" + key;
    };
    try (BoundedPreloader<Integer, String> preloader = new BoundedPreloader<>(load, keys(20), 2, "test")) {
      assertThat(preloader.heldAhead()).isEqualTo(4);
      for (int key = 0; key < 20; key++) {
        assertThat(preloader.get(key)).isEqualTo("v" + key);
        assertThat(preloader.heldAhead()).isLessThanOrEqualTo(4);
      }
      assertThat(preloader.heldAhead()).isZero();
    }
    assertThat(loads.get()).isEqualTo(20);
  }

  @Test
  public void anotherOrderOfUseIsServedAndStaysBounded() {
    AtomicInteger loads = new AtomicInteger();
    Function<Integer, String> load = key -> {
      loads.incrementAndGet();
      return "v" + key;
    };
    List<Integer> reversed = Lists.newArrayList(keys(20));
    Collections.reverse(reversed);
    try (BoundedPreloader<Integer, String> preloader = new BoundedPreloader<>(load, keys(20), 2, "test")) {
      for (int key : reversed) {
        assertThat(preloader.get(key)).isEqualTo("v" + key);
        assertThat(preloader.heldAhead()).isLessThanOrEqualTo(4);
      }
    }
    // a key used before it was loaded ahead is not loaded ahead again
    assertThat(loads.get()).isLessThanOrEqualTo(20 + 4);
  }

  @Test
  public void aKeyNotExpectedIsLoadedWhenUsed() {
    try (BoundedPreloader<Integer, String> preloader =
        new BoundedPreloader<>(key -> "v" + key, keys(3), 1, "test")) {
      assertThat(preloader.get(7)).isEqualTo("v7");
    }
  }

  @Test
  public void aFailedLoadSurfacesWhenItsValueIsUsed() {
    Function<Integer, String> load = key -> {
      if (key == 1) {
        throw new IllegalStateException("cannot read " + key);
      }
      return "v" + key;
    };
    try (BoundedPreloader<Integer, String> preloader = new BoundedPreloader<>(load, keys(3), 2, "test")) {
      assertThat(preloader.get(0)).isEqualTo("v0");
      assertThatThrownBy(() -> preloader.get(1)).isInstanceOf(IllegalStateException.class).hasMessage("cannot read 1");
      assertThat(preloader.get(2)).isEqualTo("v2");
    }
  }
}
