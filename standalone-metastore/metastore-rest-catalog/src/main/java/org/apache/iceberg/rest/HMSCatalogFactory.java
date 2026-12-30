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

package org.apache.iceberg.rest;

import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.servlet.http.HttpServlet;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.ServletSecurity;
import org.apache.hadoop.hive.metastore.ServletSecurity.AuthType;
import org.apache.hadoop.hive.metastore.ServletServerBuilder;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.hive.HiveHadoopUtil;
import org.apache.iceberg.rest.metrics.IcebergMetricsReporter;

/**
 * Catalog &amp; servlet factory.
 */
public class HMSCatalogFactory {
  private static final String SERVLET_ID_KEY = "metastore.in.test.iceberg.catalog.servlet.id";

  private final Configuration configuration;
  private final int port;
  private final String path;

  /**
   * Factory constructor.
   * <p>Called by the static method {@link HMSCatalogFactory#createServlet(Configuration)} that is
   * declared in configuration and found through introspection.</p>
   * @param conf the configuration
   */
  private HMSCatalogFactory(Configuration conf) {
    port = MetastoreConf.getIntVar(conf, MetastoreConf.ConfVars.CATALOG_SERVLET_PORT);
    path = MetastoreConf.getVar(conf, MetastoreConf.ConfVars.ICEBERG_CATALOG_SERVLET_PATH);
    this.configuration = conf;
  }
  
  /**
   * Returns the configured servlet port.
   * @return the servlet port
   */
  public int getPort() {
    return port;
  }

  /**
   * Returns the configured servlet path.
   * @return the servlet path
   */
  public String getPath() {
    return path;
  }

  /**
   * Creates the catalog instance.
   * @param authorizer authorizes reads served from the table cache; the caching catalog enforces it
   *                   on cache hits, which never reach HMS. Ignored when caching is disabled, as an
   *                   uncached load reaches HMS and is authorized there.
   * @return the catalog
   */
  private Catalog createCatalog(IcebergAuthorizer authorizer) {
    final HiveCatalog hiveCatalog = createHiveCatalog(configuration);
    long expiry = MetastoreConf.getLongVar(configuration, MetastoreConf.ConfVars.ICEBERG_CATALOG_CACHE_EXPIRY);
    return expiry > 0 ? new HMSCachingCatalog(hiveCatalog, expiry, authorizer) : hiveCatalog;
  }

  /**
   * Builds the underlying {@link HiveCatalog} from the given configuration.
   * <p>Exposed so tests can obtain a catalog through the exact production construction path rather
   * than duplicating it; the servlet path wraps the result in an {@link HMSCachingCatalog} when a
   * positive cache expiry is configured (see {@link #createCatalog(IcebergAuthorizer)}).</p>
   * @param configuration the configuration
   * @return the initialized HiveCatalog
   */
  public static HiveCatalog createHiveCatalog(Configuration configuration) {
    final Map<String, String> properties = new TreeMap<>();
    final String configUri = MetastoreConf.getVar(configuration, MetastoreConf.ConfVars.THRIFT_URIS);
    // Clear THRIFT_URIS so HiveCatalog doesn't accidentally use Thrift connection
    // when REST Catalog is embedded in HMS (same JVM).
    MetastoreConf.setVar(configuration, MetastoreConf.ConfVars.THRIFT_URIS, "");
    // This tells HiveCatalog to use Thrift connection to external HMS
    if (!StringUtils.isEmpty(configUri)) {
      properties.put(CatalogProperties.URI, configUri);
    }
    final String configWarehouse = MetastoreConf.getVar(configuration, MetastoreConf.ConfVars.WAREHOUSE);
    if (!StringUtils.isEmpty(configWarehouse)) {
      properties.put(CatalogProperties.WAREHOUSE_LOCATION, configWarehouse);
    }
    final String configExtWarehouse = MetastoreConf.getVar(configuration, MetastoreConf.ConfVars.WAREHOUSE_EXTERNAL);
    if (!StringUtils.isEmpty(configExtWarehouse)) {
      properties.put(HiveCatalog.EXTERNAL_WAREHOUSE_LOCATION, configExtWarehouse);
    }
    if (configuration.get(SERVLET_ID_KEY) != null) {
      // For the testing purpose. HiveCatalog caches a metastore client in a static field. As our tests can spin up
      // multiple HMS instances, we need a unique cache key.
      properties.put(CatalogProperties.CLIENT_POOL_CACHE_KEYS, String.format("conf:%s", SERVLET_ID_KEY));
    }
    if (MetastoreConf.getBoolVar(configuration, MetastoreConf.ConfVars.ICEBERG_CATALOG_UNIQUE_TABLE_LOCATION)) {
      properties.put(CatalogProperties.UNIQUE_TABLE_LOCATION, "true");
    }
    // The REST catalog records the authenticated caller as owner, whatever owner a client requests. Set on a copy,
    // keeping the caller's (possibly HMS-wide) configuration unchanged.
    final Configuration catalogConf = new Configuration(configuration);
    catalogConf.setBoolean(HiveHadoopUtil.CLIENT_SUPPLIED_OWNER_ENABLED, false);
    final HiveCatalog hiveCatalog = new org.apache.iceberg.hive.HiveCatalog();
    hiveCatalog.setConf(catalogConf);
    final String catalogName = MetastoreConf.getVar(configuration, MetastoreConf.ConfVars.CATALOG_DEFAULT);
    hiveCatalog.initialize(catalogName, properties);
    return hiveCatalog;
  }

  /**
   * Creates the REST catalog servlet instance.
   * @param catalog the Iceberg catalog
   * @return the servlet
   */
  private HttpServlet createServlet(Catalog catalog, IcebergAuthorizer icebergAuthorizer) {
    String authType = MetastoreConf.getVar(configuration, ConfVars.CATALOG_SERVLET_AUTH);
    // Iceberg REST client uses "catalog" by default
    List<String> scopes = Collections.singletonList("catalog");
    ServletSecurity security = new ServletSecurity(AuthType.fromString(authType), configuration, req -> scopes);
    String catalogName = MetastoreConf.getVar(configuration, ConfVars.CATALOG_DEFAULT);
    IcebergVendedCredentialProvider vendedCredentialProvider = null;
    if (MetastoreConf.getBoolVar(configuration, ConfVars.ICEBERG_CATALOG_VENDED_CREDENTIALS_ENABLED)) {
      vendedCredentialProvider = new IcebergVendedCredentialProvider(icebergAuthorizer, configuration);
    }
    List<IcebergMetricsReporter> reporters = createReporters();
    var adapter = new HMSCatalogAdapter(catalogName, catalog, icebergAuthorizer, vendedCredentialProvider, reporters);
    return security.proxy(new HMSCatalogServlet(adapter));
  }

  private List<IcebergMetricsReporter> createReporters() {
    final var classes = MetastoreConf.getClasses(configuration, ConfVars.ICEBERG_CATALOG_METRICS_REPORTERS);
    return Arrays.stream(classes).map(clazz -> {
      try {
        final var constructor = clazz.getDeclaredConstructor(Configuration.class);
        return (IcebergMetricsReporter) constructor.newInstance(configuration);
      } catch (NoSuchMethodException | InstantiationException | IllegalAccessException | InvocationTargetException e) {
        throw new IllegalArgumentException("Failed to instantiate IcebergMetricsReporter: " + clazz.getName(), e);
      }
    }).toList();
  }

  /**
   * Creates the REST catalog servlet instance.
   * @return the servlet
   */
  private HttpServlet createServlet() {
    if (port >= 0 && path != null && !path.isEmpty()) {
      // Build the authorizer first so it can be shared: the caching catalog uses it to authorize
      // cache hits, and the adapter uses it for list filtering and stage-create.
      IcebergAuthorizer icebergAuthorizer = new IcebergAuthorizer(configuration);
      return createServlet(createCatalog(icebergAuthorizer), icebergAuthorizer);
    }
    return null;
  }
  
  /**
   * Factory method to describe Iceberg servlet.
   * <p>This method name is found through configuration as {@link MetastoreConf.ConfVars#CATALOG_SERVLET_FACTORY}
   * and looked up through reflection to start from HMS.</p>
   *
   * @param configuration the configuration
   * @return the servlet descriptor instance
   */
  @SuppressWarnings("unused")
  public static ServletServerBuilder.Descriptor createServlet(Configuration configuration) {
    HMSCatalogFactory hms = new HMSCatalogFactory(configuration);
    HttpServlet servlet = hms.createServlet();
    if (servlet != null) {
      return new ServletServerBuilder.Descriptor(hms.getPort(), hms.getPath(), servlet);
    }
    return null;
  }

  /**
   * Wires a custom catalog into the REST servlet (used by tests that simulate strict REST backends).
   *
   * @param configuration the configuration
   * @param catalog the catalog backing the REST adapter
   * @return the servlet descriptor instance, or null if the servlet is disabled
   */
  public static ServletServerBuilder.Descriptor createServletWithCatalog(
      Configuration configuration, Catalog catalog) {
    HMSCatalogFactory hms = new HMSCatalogFactory(configuration);
    HttpServlet servlet = hms.createServletForCatalog(catalog);
    if (servlet != null) {
      return new ServletServerBuilder.Descriptor(hms.getPort(), hms.getPath(), servlet);
    }
    return null;
  }

  private HttpServlet createServletForCatalog(Catalog catalog) {
    if (port >= 0 && path != null && !path.isEmpty()) {
      IcebergAuthorizer icebergAuthorizer = new IcebergAuthorizer(configuration);
      return createServlet(catalog, icebergAuthorizer);
    }
    return null;
  }
}
