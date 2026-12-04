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

package org.apache.hive;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.HMSCatalogAdapter;
import org.apache.iceberg.rest.HMSCatalogServlet;
import org.apache.iceberg.rest.RESTCatalog;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;

/**
 * An Iceberg REST catalog that no metastore is behind, as Polaris is: an in-memory catalog served over HTTP. Its
 * commits produce no metastore notification event. It counts the requests it gets, by method and path.
 */
final class InMemoryRESTCatalogServer implements AutoCloseable {
  private static final String SERVLET_PATH = "/iceberg";

  private final InMemoryCatalog backend = new InMemoryCatalog();
  private final Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
  private final Server server;

  InMemoryRESTCatalogServer(Path warehouse) throws Exception {
    backend.initialize("polaris", Map.of(
        CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString(),
        CatalogProperties.FILE_IO_IMPL, HadoopFileIO.class.getName()));
    HMSCatalogAdapter adapter = new HMSCatalogAdapter("polaris", backend, null, null, List.of());

    server = new Server(0);
    ServletContextHandler context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
    context.addServlet(new ServletHolder(new CountingServlet(adapter)), SERVLET_PATH + "/*");
    server.setHandler(context);
    server.start();
  }

  /** The URI to give the REST clients. */
  String uri() {
    return "http://localhost:" + ((ServerConnector) server.getConnectors()[0]).getLocalPort() + SERVLET_PATH;
  }

  /** How many loadTable requests the table got. */
  int loadTableCount(String namespace, String table) {
    return count("GET " + SERVLET_PATH + "/v1/namespaces/" + namespace + "/tables/" + table);
  }

  /** How many loadTable requests of the table were answered 304, as the client had the table as it is. */
  int notModifiedCount(String namespace, String table) {
    return count("304 GET " + SERVLET_PATH + "/v1/namespaces/" + namespace + "/tables/" + table);
  }

  int configCount() {
    return count("GET " + SERVLET_PATH + "/v1/config");
  }

  void resetCounts() {
    requests.clear();
  }

  /** A client of this catalog that is not Hive, as another engine would be. */
  RESTCatalog newClient(Configuration conf) {
    return (RESTCatalog) CatalogUtil.buildIcebergCatalog("other_engine",
        Map.of(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST, CatalogProperties.URI, uri()),
        conf);
  }

  private int count(String request) {
    AtomicInteger count = requests.get(request);
    return count == null ? 0 : count.get();
  }

  @Override
  public void close() throws Exception {
    server.stop();
    backend.close();
  }

  private final class CountingServlet extends HMSCatalogServlet {
    CountingServlet(HMSCatalogAdapter adapter) {
      super(adapter);
    }

    @Override
    protected void service(HttpServletRequest request, HttpServletResponse response) {
      String key = request.getMethod() + " " + request.getRequestURI();
      requests.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
      super.service(request, response);
      if (response.getStatus() == HttpServletResponse.SC_NOT_MODIFIED) {
        requests.computeIfAbsent("304 " + key, k -> new AtomicInteger()).incrementAndGet();
      }
    }
  }
}
