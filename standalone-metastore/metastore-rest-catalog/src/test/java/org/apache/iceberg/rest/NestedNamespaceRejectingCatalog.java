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

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewBuilder;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * Test catalog that rejects multi-level Iceberg namespaces on table loads, similar to AWS Glue Iceberg
 * REST (HTTP 400 for {@code namespaces/db%1Ftbl/tables/snapshots}).
 */
final class NestedNamespaceRejectingCatalog implements Catalog, SupportsNamespaces, ViewCatalog {

  private final HiveCatalog delegate;

  NestedNamespaceRejectingCatalog(HiveCatalog delegate) {
    this.delegate = Preconditions.checkNotNull(delegate, "delegate");
  }

  @Override
  public void initialize(String name, Map<String, String> properties) {
    delegate.initialize(name, properties);
  }

  @Override
  public String name() {
    return delegate.name();
  }

  private static void rejectNestedNamespaceTableId(TableIdentifier identifier) {
    String[] levels = identifier.namespace().levels();
    // The servlet URL-decodes %1F before HMSCatalogAdapter splits on it, so a nested namespace can
    // arrive as a single level containing the unit separator.
    if (levels.length > 1 || Arrays.stream(levels).anyMatch(level -> level.indexOf('\u001F') >= 0)) {
      throw new IllegalArgumentException("Invalid namespace name.");
    }
  }

  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    return delegate.listTables(namespace);
  }

  @Override
  public Table loadTable(TableIdentifier identifier) {
    rejectNestedNamespaceTableId(identifier);
    return delegate.loadTable(identifier);
  }

  @Override
  public boolean dropTable(TableIdentifier identifier, boolean purge) {
    rejectNestedNamespaceTableId(identifier);
    return delegate.dropTable(identifier, purge);
  }

  @Override
  public void renameTable(TableIdentifier from, TableIdentifier to) {
    rejectNestedNamespaceTableId(from);
    rejectNestedNamespaceTableId(to);
    delegate.renameTable(from, to);
  }

  @Override
  public Table registerTable(TableIdentifier identifier, String metadataFileLocation) {
    rejectNestedNamespaceTableId(identifier);
    return delegate.registerTable(identifier, metadataFileLocation);
  }

  @Override
  public Catalog.TableBuilder buildTable(TableIdentifier identifier, Schema schema) {
    rejectNestedNamespaceTableId(identifier);
    return delegate.buildTable(identifier, schema);
  }

  @Override
  public void createNamespace(Namespace namespace, Map<String, String> metadata) {
    delegate.createNamespace(namespace, metadata);
  }

  @Override
  public List<Namespace> listNamespaces(Namespace namespace) throws NoSuchNamespaceException {
    return delegate.listNamespaces(namespace);
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(Namespace namespace) throws NoSuchNamespaceException {
    return delegate.loadNamespaceMetadata(namespace);
  }

  @Override
  public boolean dropNamespace(Namespace namespace) throws NamespaceNotEmptyException {
    return delegate.dropNamespace(namespace);
  }

  @Override
  public boolean setProperties(Namespace namespace, Map<String, String> properties)
      throws NoSuchNamespaceException {
    return delegate.setProperties(namespace, properties);
  }

  @Override
  public boolean removeProperties(Namespace namespace, java.util.Set<String> properties)
      throws NoSuchNamespaceException {
    return delegate.removeProperties(namespace, properties);
  }

  @Override
  public List<TableIdentifier> listViews(Namespace namespace) {
    return delegate.listViews(namespace);
  }

  @Override
  public View loadView(TableIdentifier identifier) {
    rejectNestedNamespaceTableId(identifier);
    return delegate.loadView(identifier);
  }

  @Override
  public ViewBuilder buildView(TableIdentifier identifier) {
    rejectNestedNamespaceTableId(identifier);
    return delegate.buildView(identifier);
  }

  @Override
  public boolean dropView(TableIdentifier identifier) {
    rejectNestedNamespaceTableId(identifier);
    return delegate.dropView(identifier);
  }

  @Override
  public void renameView(TableIdentifier from, TableIdentifier to) {
    rejectNestedNamespaceTableId(from);
    rejectNestedNamespaceTableId(to);
    delegate.renameView(from, to);
  }

  @Override
  public boolean viewExists(TableIdentifier identifier) {
    rejectNestedNamespaceTableId(identifier);
    return delegate.viewExists(identifier);
  }
}