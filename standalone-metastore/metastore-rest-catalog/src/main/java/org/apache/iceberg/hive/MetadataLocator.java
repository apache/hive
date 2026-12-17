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

package org.apache.iceberg.hive;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.TableFields;
import org.apache.hadoop.hive.metastore.api.GetProjectionsSpec;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.UnknownDBException;
import org.apache.hadoop.hive.metastore.client.builder.GetTableProjectionsSpecBuilder;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.ClientPool;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.thrift.TException;

/**
 * Fetches the location of a given metadata table.
 * <p>Since the location mutates with each transaction, this allows determining if a cached version of the
 * table is the latest known in the HMS database.</p>
 */
public class MetadataLocator {
  private static final org.slf4j.Logger LOGGER = org.slf4j.LoggerFactory.getLogger(MetadataLocator.class);
  /**
   * Fetches only what the freshness check needs: the table type, the Iceberg table type and the metadata
   * location, each table parameter being projected on its own so that HMS reads them with a single query
   * instead of loading the whole table. The names and ownership are kept for server-side filter hooks, which
   * identify the table by name and may authorize it by owner.
   */
  private static final GetProjectionsSpec LOCATION_SPEC =
      new GetTableProjectionsSpecBuilder()
          .includeDatabase()
          .includeTableName()
          .includeOwner()
          .includeOwnerType()
          .includeTableType()
          .includeParameter(BaseMetastoreTableOperations.TABLE_TYPE_PROP)
          .includeParameter(BaseMetastoreTableOperations.METADATA_LOCATION_PROP)
          .build();
  /**
   * Fallback for servers that do not support single parameter projections. {@code parameters} is a
   * multi-valued field, which such servers cannot project: they fetch and return the whole table.
   */
  private static final GetProjectionsSpec PARAM_SPEC =
      new GetTableProjectionsSpecBuilder()
          .includeParameters()
          .build();
  // Whether the server supports LOCATION_SPEC; cleared, once, on the first rejection.
  private final AtomicBoolean narrowProjection = new AtomicBoolean(true);
  private final HiveCatalog catalog;

  /**
   * Creates a locator that resolves metadata-file locations through {@code catalog}.
   * @param catalog the catalog to resolve metadata-file locations through
   */
  public MetadataLocator(HiveCatalog catalog) {
    this.catalog = catalog;
  }

  /**
   * Returns the catalog this locator resolves metadata-file locations through.
   * @return the catalog
   */
  public HiveCatalog getCatalog() {
    return catalog;
  }

  /**
   * Returns the current metadata-file location of the table identified by the given identifier. The
   * identifier may be either a base table (e.g. {@code db.table}) or one of its metadata tables
   * (e.g. {@code db.table.snapshots}), which is resolved to its base table before the lookup.
   * <p>This uses the Thrift API to fetch the table parameters, which is more efficient than fetching the entire table object.</p>
   * @param  identifier the base-table or metadata-table identifier to fetch the location for
   * @return the current metadata-file location, or null if the table (or its database/catalog) does
   *         not exist, or the identifier is neither a valid table nor a valid metadata-table identifier
   * @throws RuntimeException if the HMS lookup fails for any reason other than the object not existing
   */
  public String getLocation(TableIdentifier identifier) {
    final ClientPool<IMetaStoreClient, TException> clients = catalog.clientPool();
    final String catName = catalog.name();
    final TableIdentifier baseTableIdentifier;
    if (!catalog.isValidIdentifier(identifier)) {
      if (!isValidMetadataIdentifier(identifier)) {
        return null;
      } else {
        baseTableIdentifier = TableIdentifier.of(identifier.namespace().levels());
      }
    } else {
      baseTableIdentifier = identifier;
    }
    String database = baseTableIdentifier.namespace().level(0);
    String tableName = baseTableIdentifier.name();
    try {
      List<Table> tables =
          fetchTable(clients, catName, database, tableName);
      if (tables != null && !tables.isEmpty()) {
        Table table = tables.getFirst();
        if (table != null) {
          HiveOperationsBase.validateIcebergViewNotLoadedAsIcebergTable(table, baseTableIdentifier.toString());
          return table.getParameters().get(BaseMetastoreTableOperations.METADATA_LOCATION_PROP);
        }
      }
      return null;
    } catch (NoSuchObjectException | UnknownDBException e) {
      // HMS raises these for an unknown catalog or database. Like an empty getTables result, they mean the
      // object does not exist, so we return null and let callers treat null uniformly as not-found (matching
      // the missing-table case above).
      LOGGER.debug("Table {} not found: {}", baseTableIdentifier, e.getMessage());
      return null;
    } catch (TException e) {
      LOGGER.warn("Table {} parameters fetch failed: {}", baseTableIdentifier, e.getMessage());
      throw new RuntimeException("Failed to fetch table parameters for " + baseTableIdentifier, e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException("Interrupted while fetching table parameters for " + baseTableIdentifier, e);
    }
  }

  /**
   * Whether lookups still use the single parameter projection, i.e. the server has not rejected it.
   * @return true if the narrow projection is in use
   */
  boolean isNarrowProjection() {
    return narrowProjection.get();
  }

  /**
   * Fetches the table through the narrowest projection the server supports.
   */
  private List<Table> fetchTable(ClientPool<IMetaStoreClient, TException> clients, String catName, String database,
      String tableName) throws TException, InterruptedException {
    final List<String> names = Collections.singletonList(tableName);
    if (narrowProjection.get()) {
      try {
        return clients.run(client -> client.getTables(catName, database, names, LOCATION_SPEC));
      } catch (MetaException e) {
        String msg = e.getMessage();
        if (msg == null || !msg.contains(TableFields.INVALID_FIELDS_MESSAGE)) {
          throw e;
        }
        if (narrowProjection.compareAndSet(true, false)) {
          LOGGER.info("Metastore does not support single parameter projections, fetching whole tables: {}", msg);
        }
      }
    }
    return clients.run(client -> client.getTables(catName, database, names, PARAM_SPEC));
  }

  /**
   * Whether the identifier names a metadata table of a valid base table (e.g. {@code db.table.snapshots}),
   * following the same rule as the catalog: it is not itself a valid table identifier.
   * @param identifier the identifier
   * @return true if it is a metadata table identifier
   */
  public boolean isMetadataTableIdentifier(TableIdentifier identifier) {
    return !catalog.isValidIdentifier(identifier) && isValidMetadataIdentifier(identifier);
  }

  private boolean isValidMetadataIdentifier(TableIdentifier identifier) {
    return MetadataTableType.from(identifier.name()) != null
        && catalog.isValidIdentifier(TableIdentifier.of(identifier.namespace().levels()));
  }
}
