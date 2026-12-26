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

package org.apache.iceberg.mr;

import java.io.Closeable;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.rest.RESTCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The REST catalogs of a session, kept from one query to the next. A new catalog would ask the server for its
 * config first, and would have no table loaded before: with the one kept, loading a table that did not change
 * since gets a 304 from a server that sends ETags, instead of the whole metadata. The server is asked on every
 * load all the same, so a commit from anywhere is seen.
 *
 * <p>A catalog is kept per name and properties, so that a session setting a property gets a new one. It keeps
 * the configuration it was built with for its FileIO. Without a session, as in a task, a catalog is built for
 * every load, as for the other catalog types.
 */
final class SessionCatalogs implements Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(SessionCatalogs.class);

  private final Map<Key, Catalog> catalogs = new ConcurrentHashMap<>();

  private record Key(String name, Map<String, String> properties) {
  }

  private SessionCatalogs() {
  }

  static Catalog get(String name, Map<String, String> properties, Configuration conf) {
    SessionState session = SessionState.get();
    if (session == null || !isRest(properties)) {
      return CatalogUtil.buildIcebergCatalog(name, properties, conf);
    }
    return of(session).catalogs.computeIfAbsent(new Key(name, Map.copyOf(properties)),
        key -> CatalogUtil.buildIcebergCatalog(name, properties, conf));
  }

  private static SessionCatalogs of(SessionState session) {
    synchronized (session) {
      SessionCatalogs catalogs = session.getDynamicVar(SessionCatalogs.class);
      if (catalogs == null) {
        catalogs = new SessionCatalogs();
        session.addDynamicVar(catalogs);
      }
      return catalogs;
    }
  }

  /** Whether the catalog is kept by the current session, so that it is not to be closed after use. */
  static boolean isKept(Catalog catalog) {
    SessionState session = SessionState.get();
    if (session == null) {
      return false;
    }
    SessionCatalogs kept;
    synchronized (session) {
      kept = session.getDynamicVar(SessionCatalogs.class);
    }
    return kept != null && kept.catalogs.containsValue(catalog);
  }

  private static boolean isRest(Map<String, String> properties) {
    return CatalogUtil.ICEBERG_CATALOG_TYPE_REST.equalsIgnoreCase(properties.get(CatalogUtil.ICEBERG_CATALOG_TYPE)) ||
        RESTCatalog.class.getName().equals(properties.get(CatalogProperties.CATALOG_IMPL));
  }

  @VisibleForTesting
  int size() {
    return catalogs.size();
  }

  @Override
  public void close() {
    catalogs.values().forEach(catalog -> {
      if (catalog instanceof Closeable closeable) {
        try {
          closeable.close();
        } catch (Exception e) {
          LOG.warn("Could not close the catalog {}", catalog.name(), e);
        }
      }
    });
    catalogs.clear();
  }
}
