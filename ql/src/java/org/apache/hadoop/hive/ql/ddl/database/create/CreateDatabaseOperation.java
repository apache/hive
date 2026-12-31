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

package org.apache.hadoop.hive.ql.ddl.database.create;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.CatalogUtil;
import org.apache.hadoop.hive.metastore.Warehouse;
import org.apache.hadoop.hive.metastore.api.AlreadyExistsException;
import org.apache.hadoop.hive.metastore.api.Catalog;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.DatabaseType;
import org.apache.hadoop.hive.metastore.api.PrincipalType;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.utils.StringUtils;
import org.apache.hadoop.hive.ql.ErrorMsg;
import org.apache.hadoop.hive.ql.ddl.DDLOperation;
import org.apache.hadoop.hive.ql.ddl.DDLOperationContext;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.HiveUtils;
import org.apache.hadoop.hive.ql.session.SessionState;

/**
 * Operation process of creating a database.
 */
public class CreateDatabaseOperation extends DDLOperation<CreateDatabaseDesc> {
  private static final String DATABASE_PATH_SUFFIX = ".db";

  public CreateDatabaseOperation(DDLOperationContext context, CreateDatabaseDesc desc) {
    super(context, desc);
  }

  @Override
  public int execute() throws HiveException {
    Database database = new Database(desc.getName(), desc.getComment(), desc.getLocationUri(),
        desc.getDatabaseProperties());
    String catalogName = desc.getCatalogName();
    if (StringUtils.isEmpty(catalogName)) {
      catalogName = HiveUtils.getCurrentCatalogOrDefault(context.getConf());
    }
    database.setCatalogName(catalogName);
    database.setOwnerName(SessionState.getUserFromAuthenticator());
    database.setOwnerType(PrincipalType.USER);
    database.setType(desc.getDatabaseType());
    try {
      if (desc.getDatabaseType() == DatabaseType.NATIVE) {
        if (desc.getManagedLocationUri() != null) {
          database.setManagedLocationUri(desc.getManagedLocationUri());
        }
        makeLocationQualified(database);
        if (database.isSetLocationUri() && database.isSetManagedLocationUri() &&
            database.getLocationUri().equalsIgnoreCase(database.getManagedLocationUri())) {
          throw new HiveException("Managed and external locations for database cannot be the same");
        }
      } else if (desc.getDatabaseType() == DatabaseType.REMOTE) {
        makeLocationQualified(database);
        database.setConnector_name(desc.getConnectorName());
        database.setRemote_dbname(desc.getRemoteDbName());
      } else { // should never be here
        throw new HiveException("Unsupported database type " + database.getType() + " for " + database.getName());
      }
      context.getDb().createDatabase(database, desc.getIfNotExists());
    } catch (AlreadyExistsException ex) {
      //it would be better if AlreadyExistsException had an errorCode field....
      throw new HiveException(ex, ErrorMsg.DATABASE_ALREADY_EXISTS, desc.getName());
    }

    return 0;
  }

  private void makeLocationQualified(Database database) throws HiveException {
    String catalogName = database.getCatalogName().toLowerCase();
    String dbName = database.getName().toLowerCase();
    boolean isHiveCatalog = Warehouse.DEFAULT_CATALOG_NAME.equalsIgnoreCase(catalogName);

    String catalogLocation = null;
    boolean catalogLocationUnavailable = false;
    if (!isHiveCatalog) {
      try {
        Catalog catalog = context.getDb().getCatalog(catalogName);
        if (catalog == null) {
          throw new HiveException(ErrorMsg.CATALOG_NOT_EXISTS, catalogName);
        }
        CatalogUtil.CatalogType catalogType;
        try {
          catalogType = CatalogUtil.getCatalogType(catalog);
        } catch (IllegalArgumentException e) {
          throw new HiveException("Invalid type for catalog " + catalogName, e);
        }
        if (catalogType != CatalogUtil.CatalogType.NATIVE) {
          throw new HiveException("Catalog " + catalogName + " has type " + catalogType.getValue()
              + " and does not support local database locations");
        }
        catalogLocation = catalog.getLocationUri();
        if (StringUtils.isEmpty(catalogLocation) || catalogLocation.trim().isEmpty()) {
          throw new HiveException("Native catalog " + catalogName + " does not have a location");
        }
      } catch (HiveException e) {
        if (!isUnsupportedCatalogLookup(e)) {
          throw e;
        }
        // Catalog clients such as HiveRESTCatalogClient do not expose catalog metadata.
        // Leave the default location unspecified so the remote catalog can assign it.
        catalogLocationUnavailable = true;
      }
    }

    // -------- External location --------
    if (database.isSetLocationUri()) {
      database.setLocationUri(Utilities.getQualifiedPath(context.getConf(), new Path(database.getLocationUri())));
    } else if (isHiveCatalog || !catalogLocationUnavailable) {
      String rootDir = getExternalRootDir(catalogLocation, isHiveCatalog);
      Path path = buildDbPath(rootDir, dbName, isHiveCatalog);
      database.setLocationUri(Utilities.getQualifiedPath(context.getConf(), path));
    }

    // -------- Managed location --------
    if (database.isSetManagedLocationUri()) {
      database.setManagedLocationUri(Utilities.getQualifiedPath(context.getConf(),
          new Path(database.getManagedLocationUri())));
    } else if (isHiveCatalog || !catalogLocationUnavailable) {
      String rootDir = isHiveCatalog
              ? MetastoreConf.getVar(context.getConf(), MetastoreConf.ConfVars.WAREHOUSE)
              : catalogLocation;

      Path path = buildDbPath(rootDir, dbName, isHiveCatalog);
      String qualifiedPath = Utilities.getQualifiedPath(context.getConf(), path);
      if (!qualifiedPath.equals(database.getLocationUri())) {
        database.setManagedLocationUri(qualifiedPath);
      }
    }
  }

  private static boolean isUnsupportedCatalogLookup(Throwable throwable) {
    for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
      if (cause instanceof UnsupportedOperationException) {
        return true;
      }
    }
    return false;
  }

  private Path buildDbPath(String rootDir, String dbName, boolean isHiveCatalog) {
    if (!isHiveCatalog && Warehouse.DEFAULT_DATABASE_NAME.equalsIgnoreCase(dbName)) {
      return new Path(rootDir);
    }
    return new Path(rootDir, dbName + DATABASE_PATH_SUFFIX);
  }

  private String getExternalRootDir(String catalogLocation, boolean isHiveCatalog) {
    if (!isHiveCatalog) {
      return catalogLocation;
    }

    String rootDir = MetastoreConf.getVar(context.getConf(), MetastoreConf.ConfVars.WAREHOUSE_EXTERNAL);
    if (rootDir != null && !rootDir.trim().isEmpty()) {
      return rootDir;
    }

    LOG.warn("{} is not set, falling back to {}. This could cause external tables to use managed tablespace.",
            MetastoreConf.ConfVars.WAREHOUSE_EXTERNAL.getVarname(),
            MetastoreConf.ConfVars.WAREHOUSE.getVarname());

    return MetastoreConf.getVar(context.getConf(), MetastoreConf.ConfVars.WAREHOUSE);
  }
}
