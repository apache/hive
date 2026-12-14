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
package org.apache.hadoop.hive.conf;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;

import com.google.common.collect.Maps;
import org.apache.hadoop.conf.Configuration;

/**
 * The levels of {@link HiveConf.ConfVars#LLAP_IO_CACHE_DELETEDELTAS}, in increasing order: each level caches
 * everything the levels before it cache.
 */
public enum DeleteCacheLevel {
  NONE, METADATA, ALL;

  private static final Map<String, DeleteCacheLevel> LOOKUP =
      Maps.uniqueIndex(Arrays.asList(values()), level -> level.name().toLowerCase(Locale.ROOT));

  /**
   * Returns the configured level, ignoring case. HiveConf does not validate values loaded from a site file, so a
   * value that is not a level turns the cache off.
   */
  public static DeleteCacheLevel of(Configuration conf) {
    String value = HiveConf.getVar(conf, HiveConf.ConfVars.LLAP_IO_CACHE_DELETEDELTAS);
    return LOOKUP.getOrDefault(value.toLowerCase(Locale.ROOT), NONE);
  }
}
