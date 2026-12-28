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

import com.google.common.base.Preconditions;

import java.io.Closeable;
import java.io.IOException;
import java.time.Clock;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.servlet.http.HttpServletResponse;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.Transactions;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.commons.lang3.math.NumberUtils;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchIcebergTableException;
import org.apache.iceberg.exceptions.NoSuchIcebergViewException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.UnprocessableEntityException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Splitter;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.metrics.IcebergMetricsReporter;
import org.apache.iceberg.rest.requests.CommitTransactionRequest;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterViewRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.CreateNamespaceResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadViewResponse;
import org.apache.iceberg.rest.responses.UpdateNamespacePropertiesResponse;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Original @ <a href="https://github.com/apache/iceberg/blob/apache-iceberg-1.11.0/core/src/test/java/org/apache/iceberg/rest/RESTCatalogAdapter.java">RESTCatalogAdapter.java</a>
 * Adaptor class to translate REST requests into {@link Catalog} API calls.
 */
public class HMSCatalogAdapter implements Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(HMSCatalogAdapter.class);
  private static final Splitter SLASH = Splitter.on('/').omitEmptyStrings();

  private static final String PAGE_TOKEN = "pageToken";
  private static final String PAGE_SIZE = "pageSize";
  private static final String PARENT = "parent";

  private static final String PREFIX_VAR = "prefix";
  private static final String PREFIX_PLACEHOLDER = "{" + PREFIX_VAR + "}";

  /** Index of the first prefix segment, right after "v1". */
  private static final int PREFIX_START = 1;

  private static final Map<Class<? extends Exception>, Integer> EXCEPTION_ERROR_CODES =
      ImmutableMap.<Class<? extends Exception>, Integer>builder()
          .put(IllegalArgumentException.class, 400)
          .put(ValidationException.class, 400)
          .put(NamespaceNotEmptyException.class, 409)
          .put(NotAuthorizedException.class, 401)
          .put(ForbiddenException.class, 403)
          .put(NoSuchNamespaceException.class, 404)
          .put(NoSuchTableException.class, 404)
          .put(NotFoundException.class, 404)
          .put(NoSuchViewException.class, 404)
          .put(NoSuchIcebergTableException.class, 404)
          .put(NoSuchIcebergViewException.class, 404)
          .put(UnsupportedOperationException.class, 406)
          .put(AlreadyExistsException.class, 409)
          .put(CommitFailedException.class, 409)
          .put(UnprocessableEntityException.class, 422)
          .put(CommitStateUnknownException.class, 500)
          .buildOrThrow();

  private final String catalogName;
  private final Catalog catalog;
  private final SupportsNamespaces asNamespaceCatalog;
  private final ViewCatalog asViewCatalog;
  private final IcebergAuthorizer icebergAuthorizer;
  private final IcebergVendedCredentialProvider credentialProvider;
  private final List<IcebergMetricsReporter> metricsReporters;
  private final Clock clock = Clock.systemUTC();

  /**
   * Creates an adapter that dispatches Iceberg REST Catalog requests to {@code catalog}.
   *
   * @param catalogName the catalog name used when checking authorization
   * @param catalog the underlying catalog, which must implement {@link SupportsNamespaces} and
   *     {@link ViewCatalog}
   * @param icebergAuthorizer authorizer used to filter list results and validate table
   *     locations, or {@code null} to skip authorization
   * @param metricsReporters reporters notified when a {@code reportMetrics} request is received
   */
  public HMSCatalogAdapter(String catalogName, Catalog catalog, IcebergAuthorizer icebergAuthorizer,
      IcebergVendedCredentialProvider credentialProvider, List<IcebergMetricsReporter> metricsReporters) {
    Preconditions.checkArgument(catalog instanceof SupportsNamespaces);
    Preconditions.checkArgument(catalog instanceof ViewCatalog);
    this.catalogName = catalogName;
    this.catalog = catalog;
    this.asNamespaceCatalog = (SupportsNamespaces) catalog;
    this.asViewCatalog = (ViewCatalog) catalog;
    this.icebergAuthorizer = icebergAuthorizer;
    this.credentialProvider = credentialProvider;
    this.metricsReporters = metricsReporters;
  }

  enum Route {
    CONFIG(HTTPMethod.GET, ResourcePaths.config(), null),
    LIST_NAMESPACES(HTTPMethod.GET, ResourcePaths.V1_NAMESPACES, null),
    CREATE_NAMESPACE(HTTPMethod.POST, ResourcePaths.V1_NAMESPACES, CreateNamespaceRequest.class),
    NAMESPACE_EXISTS(HTTPMethod.HEAD, ResourcePaths.V1_NAMESPACE),
    LOAD_NAMESPACE(HTTPMethod.GET, ResourcePaths.V1_NAMESPACE, null),
    DROP_NAMESPACE(HTTPMethod.DELETE, ResourcePaths.V1_NAMESPACE),
    UPDATE_NAMESPACE(HTTPMethod.POST, ResourcePaths.V1_NAMESPACE_PROPERTIES, UpdateNamespacePropertiesRequest.class),
    LIST_TABLES(HTTPMethod.GET, ResourcePaths.V1_TABLES, null),
    CREATE_TABLE(HTTPMethod.POST, ResourcePaths.V1_TABLES, CreateTableRequest.class),
    TABLE_EXISTS(HTTPMethod.HEAD, ResourcePaths.V1_TABLE),
    LOAD_TABLE(HTTPMethod.GET, ResourcePaths.V1_TABLE, null),
    REGISTER_TABLE(HTTPMethod.POST, ResourcePaths.V1_TABLE_REGISTER, RegisterTableRequest.class),
    UPDATE_TABLE(HTTPMethod.POST, ResourcePaths.V1_TABLE, UpdateTableRequest.class),
    DROP_TABLE(HTTPMethod.DELETE, ResourcePaths.V1_TABLE),
    RENAME_TABLE(HTTPMethod.POST, ResourcePaths.V1_TABLE_RENAME, RenameTableRequest.class),
    REPORT_METRICS(HTTPMethod.POST, ResourcePaths.V1_TABLE_METRICS, ReportMetricsRequest.class),
    COMMIT_TRANSACTION(HTTPMethod.POST, ResourcePaths.V1_TRANSACTIONS_COMMIT, CommitTransactionRequest.class),
    LIST_VIEWS(HTTPMethod.GET, ResourcePaths.V1_VIEWS, null),
    VIEW_EXISTS(HTTPMethod.HEAD, ResourcePaths.V1_VIEW),
    LOAD_VIEW(HTTPMethod.GET, ResourcePaths.V1_VIEW, null),
    CREATE_VIEW(HTTPMethod.POST, ResourcePaths.V1_VIEWS, CreateViewRequest.class),
    UPDATE_VIEW(HTTPMethod.POST, ResourcePaths.V1_VIEW, UpdateTableRequest.class),
    RENAME_VIEW(HTTPMethod.POST, ResourcePaths.V1_VIEW_RENAME, RenameTableRequest.class),
    DROP_VIEW(HTTPMethod.DELETE, ResourcePaths.V1_VIEW),
    REGISTER_VIEW(HTTPMethod.POST, ResourcePaths.V1_VIEW_REGISTER, RegisterViewRequest.class);

    private final HTTPMethod method;
    private final int requiredLength;
    private final Map<Integer, String> requirements;
    private final Map<Integer, String> variables;
    private final Class<? extends RESTRequest> requestClass;
    private final String pathTemplate;
    private final boolean acceptsPrefix;

    Route(HTTPMethod method, String pattern) {
      this(method, pattern, null);
    }

    Route(
        HTTPMethod method,
        String pattern,
        Class<? extends RESTRequest> requestClass) {
      this.method = method;
      this.pathTemplate = pattern;

      List<String> segments = SLASH.splitToList(pattern);
      this.acceptsPrefix = segments.contains(PREFIX_PLACEHOLDER);

      // parse the pattern into requirements and variables
      List<String> parts = segments.stream().filter(s -> !PREFIX_PLACEHOLDER.equals(s)).toList();
      ImmutableMap.Builder<Integer, String> requirementsBuilder = ImmutableMap.builder();
      ImmutableMap.Builder<Integer, String> variablesBuilder = ImmutableMap.builder();
      for (int pos = 0; pos < parts.size(); pos += 1) {
        String part = parts.get(pos);
        if (part.startsWith("{") && part.endsWith("}")) {
          variablesBuilder.put(pos, part.substring(1, part.length() - 1));
        } else {
          requirementsBuilder.put(pos, part);
        }
      }

      this.requestClass = requestClass;
      this.requiredLength = parts.size();
      this.requirements = requirementsBuilder.build();
      this.variables = variablesBuilder.build();
    }

    /** Number of extra segments in the request, i.e. the prefix length. */
    private int prefixLength(List<String> requestPath) {
      return requestPath.size() - requiredLength;
    }

    /** Maps a template index to a request-path index, skipping prefix segments. */
    private int mappedIndex(int templateIndex, int prefixLength) {
      return templateIndex < PREFIX_START ? templateIndex : templateIndex + prefixLength;
    }

    private boolean matches(HTTPMethod requestMethod, List<String> requestPath) {
      if (method != requestMethod) {
        return false;
      }

      // A multi-segment prefix like "catalogs/my_catalog" gives prefixLength == 2
      int prefixLength = prefixLength(requestPath);

      // If the path is too short, or too long but the route doesn't support a prefix, reject.
      if (prefixLength < 0 || (prefixLength > 0 && !acceptsPrefix)) {
        return false;
      }

      for (Map.Entry<Integer, String> requirement : requirements.entrySet()) {
        String actual = requestPath.get(mappedIndex(requirement.getKey(), prefixLength));
        if (!requirement.getValue().equalsIgnoreCase(actual)) {
          return false;
        }
      }
      return true;
    }

    private Map<String, String> variables(List<String> requestPath) {
      int prefixLength = prefixLength(requestPath);

      ImmutableMap.Builder<String, String> vars = ImmutableMap.builder();
      for (Map.Entry<Integer, String> var : variables.entrySet()) {
        vars.put(var.getValue(), requestPath.get(mappedIndex(var.getKey(), prefixLength)));
      }

      if (prefixLength > 0) {
        // Clients insert the configured prefix verbatim, so "catalogs/sales" arrives
        // as two segments; rejoin them. An encoded %2F inside a prefix is not preserved.
        String prefix = String.join("/",
            requestPath.subList(PREFIX_START, PREFIX_START + prefixLength));
        // The HMS backend serves a single HiveCatalog and does not scope by prefix yet.
        LOG.debug("Ignoring request prefix '{}' for route {}", prefix, this);
        vars.put(PREFIX_VAR, prefix);
      }
      return vars.build();
    }

    public static Pair<Route, Map<String, String>> from(HTTPMethod method, String path) {
      List<String> parts = SLASH.splitToList(path);
      Route best = null;
      for (Route candidate : Route.values()) {
        if (candidate.matches(method, parts)
            && (best == null || candidate.prefixLength(parts) < best.prefixLength(parts))) {
          best = candidate;
        }
      }
      return best == null ? null : Pair.of(best, best.variables(parts));
    }

    public Class<? extends RESTRequest> requestClass() {
      return requestClass;
    }
  }

  private ConfigResponse config() {
    final List<Endpoint> endpoints = Arrays.stream(Route.values())
        .map(r -> Endpoint.create(r.method.name(), r.pathTemplate)).toList();
    return ConfigResponse.builder().withEndpoints(endpoints).build();
  }

  /**
   * Paging parameters of a list request. Without pageSize the listing is unpaged, expressed as a
   * single unbounded first page. This relies on CatalogHandlers.paginate treating a null token as
   * the first page and returning a null next-page-token once the list is exhausted.
   */
  private record PageRequest(String token, String size) {
    private static final PageRequest UNPAGED =
        new PageRequest(null, String.valueOf(Integer.MAX_VALUE));

    static PageRequest from(Map<String, String> vars) {
      String size = vars.get(PAGE_SIZE);
      if (size == null) {
        return UNPAGED; // token ignored, as upstream; keeping it would overflow token + MAX_VALUE
      }
      Preconditions.checkArgument(NumberUtils.toInt(size, 0) > 0,
          "Invalid %s: %s, must be a positive integer", PAGE_SIZE, size);
      return new PageRequest(vars.get(PAGE_TOKEN), size);
    }
  }

  private ListNamespacesResponse listNamespaces(Map<String, String> vars) {
    Namespace parent = vars.containsKey(PARENT)
        ? RESTUtil.namespaceFromQueryParam(vars.get(PARENT))
        : Namespace.empty();
    PageRequest page = PageRequest.from(vars);
    ListNamespacesResponse response =
        CatalogHandlers.listNamespaces(asNamespaceCatalog, parent, page.token(), page.size());
    if (icebergAuthorizer == null) {
      return response;
    }
    return ListNamespacesResponse.builder()
        .addAll(icebergAuthorizer.filterNamespaces(catalogName, response.namespaces()))
        .nextPageToken(response.nextPageToken())
        .build();
  }

  private CreateNamespaceResponse createNamespace(Object body) {
    CreateNamespaceRequest request = castRequest(CreateNamespaceRequest.class, body);
    return CatalogHandlers.createNamespace(asNamespaceCatalog, request);
  }

  private RESTResponse namespaceExists(Map<String, String> vars) {
    Namespace namespace = namespaceFromPathVars(vars);
    CatalogHandlers.namespaceExists(asNamespaceCatalog, namespace);
    return null;
  }

  private GetNamespaceResponse loadNamespace(Map<String, String> vars) {
    Namespace namespace = namespaceFromPathVars(vars);
    return CatalogHandlers.loadNamespace(asNamespaceCatalog, namespace);
  }

  private RESTResponse dropNamespace(Map<String, String> vars) {
    CatalogHandlers.dropNamespace(asNamespaceCatalog, namespaceFromPathVars(vars));
    return null;
  }

  private UpdateNamespacePropertiesResponse updateNamespace(Map<String, String> vars, Object body) {
    Namespace namespace = namespaceFromPathVars(vars);
    UpdateNamespacePropertiesRequest request =
        castRequest(UpdateNamespacePropertiesRequest.class, body);
    return CatalogHandlers.updateNamespaceProperties(asNamespaceCatalog, namespace, request);
  }

  private ListTablesResponse listTables(Map<String, String> vars) {
    Namespace namespace = namespaceFromPathVars(vars);
    PageRequest page = PageRequest.from(vars);
    ListTablesResponse response = CatalogHandlers.listTables(catalog, namespace, page.token(), page.size());
    if (icebergAuthorizer == null) {
      return response;
    }
    return ListTablesResponse.builder()
        .addAll(icebergAuthorizer.filterTables(catalogName, response.identifiers()))
        .nextPageToken(response.nextPageToken())
        .build();
  }

  private LoadTableResponse createTable(
      Set<AccessDelegationMode> accessDelegationModes,
      Map<String, String> vars,
      Object body) {
    Namespace namespace = namespaceFromPathVars(vars);
    CreateTableRequest request = castRequest(CreateTableRequest.class, body);
    request.validate();
    LoadTableResponse response;
    if (request.stageCreate()) {
      Map<String, String> namespaceMetadata = asNamespaceCatalog.loadNamespaceMetadata(namespace);
      icebergAuthorizer.validateStageCreateTable(catalogName, namespace, namespaceMetadata, request);
      response = CatalogHandlers.stageTableCreate(catalog, namespace, request);
      // The client would write the staged table under the locations it was given
      requireStoredLocations(TableIdentifier.of(namespace, request.name()), response.tableMetadata().location());
    } else {
      response = CatalogHandlers.createTable(catalog, namespace, request);
    }
    return withCredentials(accessDelegationModes, TableIdentifier.of(namespace, request.name()), response);
  }

  private RESTResponse dropTable(Map<String, String> vars) {
    TableIdentifier ident = identFromPathVars(vars);
    if (PropertyUtil.propertyAsBoolean(vars, "purgeRequested", false)) {
      String location = catalog.loadTable(ident).location();
      icebergAuthorizer.validateDropTablePurge(catalogName, ident, location);
      CatalogHandlers.purgeTable(catalog, ident);
    } else {
      CatalogHandlers.dropTable(catalog, ident);
    }
    return null;
  }

  private RESTResponse tableExists(Map<String, String> vars) {
    TableIdentifier ident = identFromPathVars(vars);
    CatalogHandlers.tableExists(catalog, ident);
    return null;
  }

  private LoadTableResponse loadTable(Set<AccessDelegationMode> delegationModes, Map<String, String> vars) {
    TableIdentifier ident = identFromPathVars(vars);
    String snapshots = vars.get(RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER);
    RESTCatalogProperties.SnapshotMode mode = RESTCatalogProperties.SNAPSHOT_LOADING_MODE_DEFAULT;
    if (snapshots != null) {
      mode = RESTCatalogProperties.SnapshotMode.valueOf(snapshots.toUpperCase(Locale.ROOT));
    }
    LoadTableResponse response = CatalogHandlers.loadTable(catalog, ident, mode);
    return withCredentials(delegationModes, ident, response, mode);
  }

  private LoadTableResponse registerTable(
      Set<AccessDelegationMode> delegationModes,
      Map<String, String> vars,
      Object body) {
    Namespace namespace = namespaceFromPathVars(vars);
    RegisterTableRequest request = castRequest(RegisterTableRequest.class, body);
    request.validate();
    Map<String, String> namespaceMetadata = asNamespaceCatalog.loadNamespaceMetadata(namespace);
    icebergAuthorizer.validateRegisterTable(catalogName, namespace, namespaceMetadata, request);
    LoadTableResponse response = CatalogHandlers.registerTable(catalog, namespace, request);
    return withCredentials(delegationModes, TableIdentifier.of(namespace, request.name()), response);
  }

  private LoadTableResponse updateTable(
      Set<AccessDelegationMode> delegationModes,
      Map<String, String> vars,
      Object body) {
    TableIdentifier ident = identFromPathVars(vars);
    UpdateTableRequest request = castRequest(UpdateTableRequest.class, body);
    requireWritable(ident);
    LoadTableResponse response = CatalogHandlers.updateTable(catalog, ident, request);
    return withCredentials(delegationModes, ident, response);
  }

  private RESTResponse renameTable(Object body) {
    RenameTableRequest request = castRequest(RenameTableRequest.class, body);
    CatalogHandlers.renameTable(catalog, request);
    return null;
  }

  private RESTResponse reportMetrics(Map<String, String> vars, Object body) {
    final TableIdentifier ident = identFromPathVars(vars);
    final var report = castRequest(ReportMetricsRequest.class, body).report();
    final var receivedAt = clock.instant();
    metricsReporters.forEach(reporter -> reporter.report(catalogName, ident, report, receivedAt));
    return null;
  }

  private RESTResponse commitTransaction(Object body) {
    CommitTransactionRequest request = castRequest(CommitTransactionRequest.class, body);
    request.tableChanges().forEach(change -> requireWritable(change.identifier()));
    commitTransaction(catalog, request);
    return null;
  }

  private ListTablesResponse listViews(Map<String, String> vars) {
    Namespace namespace = namespaceFromPathVars(vars);
    PageRequest page = PageRequest.from(vars);
    ListTablesResponse response = CatalogHandlers.listViews(asViewCatalog, namespace, page.token(), page.size());
    if (icebergAuthorizer == null) {
      return response;
    }
    return ListTablesResponse.builder()
        .addAll(icebergAuthorizer.filterViews(catalogName, response.identifiers()))
        .nextPageToken(response.nextPageToken())
        .build();
  }

  private LoadViewResponse createView(Map<String, String> vars, Object body) {
    Namespace namespace = namespaceFromPathVars(vars);
    CreateViewRequest request = castRequest(CreateViewRequest.class, body);
    return CatalogHandlers.createView(asViewCatalog, namespace, request);
  }

  private RESTResponse viewExists(Map<String, String> vars) {
    TableIdentifier ident = viewIdentFromPathVars(vars);
    CatalogHandlers.viewExists(asViewCatalog, ident);
    return null;
  }

  private LoadViewResponse loadView(Map<String, String> vars) {
    TableIdentifier ident = viewIdentFromPathVars(vars);
    return CatalogHandlers.loadView(asViewCatalog, ident);
  }

  private LoadViewResponse updateView(Map<String, String> vars, Object body) {
    TableIdentifier ident = viewIdentFromPathVars(vars);
    UpdateTableRequest request = castRequest(UpdateTableRequest.class, body);
    return CatalogHandlers.updateView(asViewCatalog, ident, request);
  }

  private RESTResponse renameView(Object body) {
    RenameTableRequest request = castRequest(RenameTableRequest.class, body);
    CatalogHandlers.renameView(asViewCatalog, request);
    return null;
  }

  private RESTResponse dropView(Map<String, String> vars) {
    CatalogHandlers.dropView(asViewCatalog, viewIdentFromPathVars(vars));
    return null;
  }

  private LoadViewResponse registerView(Map<String, String> vars, Object body) {
    Namespace namespace = namespaceFromPathVars(vars);
    RegisterViewRequest request = castRequest(RegisterViewRequest.class, body);
    return CatalogHandlers.registerView(asViewCatalog, namespace, request);
  }

  private LoadTableResponse withCredentials(
      Set<AccessDelegationMode> accessDelegationModes,
      TableIdentifier ident,
      LoadTableResponse response) {
    return withCredentials(accessDelegationModes, ident, response, RESTCatalogProperties.SnapshotMode.ALL);
  }

  private LoadTableResponse withCredentials(
      Set<AccessDelegationMode> accessDelegationModes,
      TableIdentifier ident,
      LoadTableResponse response,
      RESTCatalogProperties.SnapshotMode snapshotMode) {
    if (credentialProvider == null) {
      return response;
    }

    final var translator = credentialProvider.translatorFor(response.tableMetadata().location());
    if (translator.isPresent()) {
      return withClientLocations(accessDelegationModes, ident, response, snapshotMode, translator.get());
    }

    if (accessDelegationModes.contains(AccessDelegationMode.VENDED_CREDENTIALS)) {
      return withVendedCredentials(ident, response);
    }

    if (accessDelegationModes.contains(AccessDelegationMode.REMOTE_SIGNING)) {
      LOG.warn("Remote signing is not supported. Ignoring...");
    }

    return response;
  }

  /**
   * Returns the client-facing view of a table whose locations are translated, never its stored metadata.
   *
   * <p>Only the snapshots the client asked for are translated. Credentials are vended from the stored metadata,
   * read-only.
   */
  private LoadTableResponse withClientLocations(
      Set<AccessDelegationMode> accessDelegationModes,
      TableIdentifier ident,
      LoadTableResponse response,
      RESTCatalogProperties.SnapshotMode snapshotMode,
      ClientLocationTranslator translator) {
    final Table table = catalog.loadTable(ident);
    if (!(table instanceof HasTableOperations hasOperations)) {
      throw new IllegalStateException("Cannot translate the locations of table " + ident + ": no table operations");
    }
    final TableMetadata stored = hasOperations.operations().current();
    // Only the snapshots the client asked for are translated
    final TableMetadata requested = snapshotMode == RESTCatalogProperties.SnapshotMode.REFS
        ? TableMetadata.buildFrom(stored)
            .withMetadataLocation(stored.metadataFileLocation())
            .suppressHistoricalSnapshots()
            .build()
        : stored;
    final TableMetadata translated = translate(translator, ident, requested, table.io());
    final var builder = LoadTableResponse.builder()
        .withTableMetadata(translated)
        .addAllConfig(response.config());
    if (accessDelegationModes.contains(AccessDelegationMode.VENDED_CREDENTIALS)) {
      builder.addAllCredentials(credentialProvider.vend(catalogName, ident, stored, translator));
    } else if (accessDelegationModes.contains(AccessDelegationMode.REMOTE_SIGNING)) {
      LOG.warn("Remote signing is not supported. Ignoring...");
    }
    return builder.build();
  }

  /**
   * Translates the metadata of a table and checks the result.
   *
   * <p>The translation failure is logged but not returned: its message may name stored locations.
   */
  private static TableMetadata translate(
      ClientLocationTranslator translator, TableIdentifier ident, TableMetadata stored, FileIO io) {
    final TableMetadata translated;
    try {
      translated = translator.translate(ident, stored, io);
    } catch (RuntimeException e) {
      LOG.error("Failed to translate the locations of table {}", ident, e);
      throw new IllegalStateException("Cannot translate the locations of table " + ident);
    }
    if (translated == null || !stored.uuid().equals(translated.uuid())) {
      throw new IllegalStateException("The translation of table " + ident + " does not have its UUID");
    }
    final Path clientLocation = translator.toClientLocation(new Path(stored.location()));
    if (!clientLocation.equals(new Path(translated.location()))) {
      throw new IllegalStateException("The translation of table " + ident + " does not have its client location");
    }
    final String metadataLocation = translated.metadataFileLocation();
    if (metadataLocation == null || !isUnder(new Path(metadataLocation), clientLocation)) {
      throw new IllegalStateException(
          "The translation of table " + ident + " does not have a metadata file under its client location");
    }
    return translated;
  }

  private static boolean isUnder(Path path, Path root) {
    for (Path p = path; p != null; p = p.getParent()) {
      if (p.equals(root)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Rejects writes to an existing table whose locations are translated.
   *
   * <p>A client writes under the locations it was given, so its commit would mix client-facing locations into the
   * stored metadata. Creating a table is not affected: the client then chooses the locations that are stored.
   */
  private void requireWritable(TableIdentifier ident) {
    if (credentialProvider == null) {
      return;
    }
    final String location;
    try {
      location = catalog.loadTable(ident).location();
    } catch (NoSuchTableException e) {
      return;
    }
    requireStoredLocations(ident, location);
  }

  private void requireStoredLocations(TableIdentifier ident, String location) {
    if (credentialProvider != null && credentialProvider.translatorFor(location).isPresent()) {
      throw new UnsupportedOperationException(
          "Table " + ident + " is exposed under client-facing locations and is read-only through this catalog");
    }
  }

  private LoadTableResponse withVendedCredentials(TableIdentifier ident, LoadTableResponse response) {
    final var credentials = credentialProvider.vend(catalogName, ident, response.tableMetadata());
    return LoadTableResponse.builder()
        .withTableMetadata(response.tableMetadata())
        .addAllConfig(response.config())
        .addAllCredentials(credentials).build();
  }

  /**
   * This is a very simplistic approach that only validates the requirements for each table and does
   * not do any other conflict detection. Therefore, it does not guarantee true transactional
   * atomicity, which is left to the implementation details of a REST server.
   */
  private static void commitTransaction(Catalog catalog, CommitTransactionRequest request) {
    List<Transaction> transactions = Lists.newArrayList();

    for (UpdateTableRequest tableChange : request.tableChanges()) {
      Table table = catalog.loadTable(tableChange.identifier());
      if (table instanceof BaseTable baseTable) {
        Transaction transaction = Transactions.newTransaction(
                tableChange.identifier().toString(), baseTable.operations());
        transactions.add(transaction);

        BaseTransaction.TransactionTable txTable =
            (BaseTransaction.TransactionTable) transaction.table();

        // this performs validations and makes temporary commits that are in-memory
        CatalogHandlers.commit(txTable.operations(), tableChange);
      } else {
        throw new IllegalStateException("Cannot wrap catalog that does not produce BaseTable");
      }
    }
    // only commit if validations passed previously
    transactions.forEach(Transaction::commitTransaction);
  }

  @SuppressWarnings({"unchecked"})
  private <T extends RESTResponse> T handleRequest(
      Route route,
      Set<AccessDelegationMode> accessDelegationModes,
      Map<String, String> vars,
      Object body) {
    return (T) switch (route) {
      case CONFIG -> config();
      case LIST_NAMESPACES -> listNamespaces(vars);
      case CREATE_NAMESPACE -> createNamespace(body);
      case NAMESPACE_EXISTS -> namespaceExists(vars);
      case LOAD_NAMESPACE -> loadNamespace(vars);
      case DROP_NAMESPACE -> dropNamespace(vars);
      case UPDATE_NAMESPACE -> updateNamespace(vars, body);
      case LIST_TABLES -> listTables(vars);
      case CREATE_TABLE -> createTable(accessDelegationModes, vars, body);
      case DROP_TABLE -> dropTable(vars);
      case TABLE_EXISTS -> tableExists(vars);
      case LOAD_TABLE -> loadTable(accessDelegationModes, vars);
      case REGISTER_TABLE -> registerTable(accessDelegationModes, vars, body);
      case UPDATE_TABLE -> updateTable(accessDelegationModes, vars, body);
      case RENAME_TABLE -> renameTable(body);
      case REPORT_METRICS -> reportMetrics(vars, body);
      case COMMIT_TRANSACTION -> commitTransaction(body);
      case LIST_VIEWS -> listViews(vars);
      case CREATE_VIEW -> createView(vars, body);
      case VIEW_EXISTS -> viewExists(vars);
      case LOAD_VIEW -> loadView(vars);
      case UPDATE_VIEW -> updateView(vars, body);
      case RENAME_VIEW -> renameView(body);
      case DROP_VIEW -> dropView(vars);
      case REGISTER_VIEW -> registerView(vars, body);
    };
  }

  <T extends RESTResponse> T execute(
      HTTPMethod method,
      String path,
      Set<AccessDelegationMode> accessDelegationModes,
      Map<String, String> queryParams,
      Object body,
      HttpServletResponse response) throws IOException {
    ErrorResponse.Builder errorBuilder = ErrorResponse.builder();
    Pair<Route, Map<String, String>> routeAndVars = Route.from(method, path);
    if (routeAndVars != null) {
      try {
        ImmutableMap.Builder<String, String> vars = ImmutableMap.builder();
        if (queryParams != null) {
          vars.putAll(queryParams);
        }
        vars.putAll(routeAndVars.second());
        return handleRequest(routeAndVars.first(), accessDelegationModes, vars.build(), body);
      } catch (RuntimeException e) {
        configureResponseFromException(e, errorBuilder);
      }
    } else {
      errorBuilder
          .responseCode(400)
          .withType("BadRequestException")
          .withMessage(String.format("No route for request: %s %s", method, path));
    }
    ErrorResponse error = errorBuilder.build();
    response.setStatus(error.code());
    RESTObjectMapper.mapper().writeValue(response.getWriter(), error);
    return null;
  }

  /**
   * Closes the configured metrics reporters. The caller remains responsible for closing the
   * underlying catalog backing this REST catalog.
   */
  @Override
  public void close() {
    for (IcebergMetricsReporter reporter : metricsReporters) {
      try {
        reporter.close();
      } catch (IOException e) {
        LOG.error("Failed to close metrics reporter: {}", reporter, e);
      }
    }
  }


  private static class BadRequestType extends RuntimeException {
    private BadRequestType(Class<?> requestType, Object request) {
      super(String.format("Invalid request object, not a %s: %s", requestType.getName(), request));
    }
  }

  /**
   * Casts {@code request} to {@code requestType}, throwing a {@code 400 Bad Request} error if
   * the request body does not match the type expected by the route.
   *
   * @param requestType the type expected by the route
   * @param request the deserialized request body
   * @param <T> the expected request type
   * @return {@code request} cast to {@code requestType}
   * @throws BadRequestType if {@code request} is not an instance of {@code requestType}
   */
  public static <T> T castRequest(Class<T> requestType, Object request) {
    if (requestType.isInstance(request)) {
      return requestType.cast(request);
    }
    throw new BadRequestType(requestType, request);
  }


  /**
   * Populates {@code errorBuilder} with the HTTP status, error type, and message derived from
   * {@code exc}, logging the exception at a level appropriate to its severity.
   *
   * @param exc the exception raised while processing the request
   * @param errorBuilder the builder to populate with the derived error response
   */
  public static void configureResponseFromException(
      Exception exc, ErrorResponse.Builder errorBuilder) {
    var errorCode = EXCEPTION_ERROR_CODES.getOrDefault(exc.getClass(), 500);
    errorBuilder.responseCode(errorCode).withType(exc.getClass().getSimpleName()).withMessage(exc.getMessage());
    // avoid exposing stack traces for client errors but include them for server errors to aid debugging
    if (errorCode >= 500) {
      LOG.error("A server error happened while processing REST request", exc);
      errorBuilder.withStackTrace(exc);
    } else {
      LOG.info("A client error happened while processing REST request: {}", exc.getMessage());
    }
  }

  private static Namespace namespaceFromPathVars(Map<String, String> pathVars) {
    return RESTUtil.decodeNamespace(pathVars.get("namespace"), "%1F");
  }

  private static TableIdentifier identFromPathVars(Map<String, String> pathVars) {
    return TableIdentifier.of(
        namespaceFromPathVars(pathVars), RESTUtil.decodeString(pathVars.get("table")));
  }

  private static TableIdentifier viewIdentFromPathVars(Map<String, String> pathVars) {
    return TableIdentifier.of(
        namespaceFromPathVars(pathVars), RESTUtil.decodeString(pathVars.get("view")));
  }
}
