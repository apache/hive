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

package org.apache.iceberg.mr.hive.test;

import java.io.File;
import org.apache.hadoop.hive.metastore.HiveMetaException;
import org.apache.hadoop.hive.metastore.MetaStoreSchemaInfo;

/**
 * Resolves Derby schema scripts when tests run from the {@code iceberg-handler} module directory.
 */
public class IcebergHandlerRESTCatalogSchemaInfo extends MetaStoreSchemaInfo {
  private static final String BASE_DIR = System.getProperty("basedir");

  public IcebergHandlerRESTCatalogSchemaInfo(String metastoreHome, String dbType) throws HiveMetaException {
    super(metastoreHome, dbType);
  }

  @Override
  public String getMetaStoreScriptDir() {
    String hiveRoot = System.getProperty("hive.root");
    if (hiveRoot != null) {
      File repoRelative =
          new File(hiveRoot, "standalone-metastore/metastore-server/src/main/sql/derby");
      if (repoRelative.isDirectory()) {
        return repoRelative.getAbsolutePath();
      }
    }
    return new File(BASE_DIR, "../../standalone-metastore/metastore-server/src/main/sql/derby").getAbsolutePath();
  }
}
