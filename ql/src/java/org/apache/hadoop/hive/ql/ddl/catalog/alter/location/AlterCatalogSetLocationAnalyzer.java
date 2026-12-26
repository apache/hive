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

package org.apache.hadoop.hive.ql.ddl.catalog.alter.location;

import org.apache.hadoop.hive.metastore.CatalogUtil;
import org.apache.hadoop.hive.metastore.api.Catalog;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.ddl.DDLSemanticAnalyzerFactory.DDLType;
import org.apache.hadoop.hive.ql.ddl.catalog.alter.AbstractAlterCatalogAnalyzer;
import org.apache.hadoop.hive.ql.ddl.catalog.alter.AbstractAlterCatalogDesc;
import org.apache.hadoop.hive.ql.parse.ASTNode;
import org.apache.hadoop.hive.ql.parse.HiveParser;
import org.apache.hadoop.hive.ql.parse.SemanticException;

/**
 * Analyzer for catalog set location commands.
 */
@DDLType(types = HiveParser.TOK_ALTERCATALOG_LOCATION)
public class AlterCatalogSetLocationAnalyzer extends AbstractAlterCatalogAnalyzer {
  public AlterCatalogSetLocationAnalyzer(QueryState queryState) throws SemanticException {
    super(queryState);
  }

  @Override
  protected AbstractAlterCatalogDesc buildAlterCatalogDesc(ASTNode root) throws SemanticException {
    String catalogName = getUnescapedName((ASTNode) root.getChild(0));
    Catalog catalog = getCatalog(catalogName);
    CatalogUtil.CatalogType catalogType;
    try {
      catalogType = CatalogUtil.getCatalogType(catalog);
    } catch (IllegalArgumentException e) {
      throw new SemanticException("Invalid type for catalog " + catalogName + ": " + e.getMessage());
    }
    if (catalogType != CatalogUtil.CatalogType.NATIVE) {
      throw new SemanticException("A " + catalogType.getValue() + " catalog does not support a location");
    }
    throw new SemanticException("Location of catalog " + catalogName + " can't be changed.");
  }
}
