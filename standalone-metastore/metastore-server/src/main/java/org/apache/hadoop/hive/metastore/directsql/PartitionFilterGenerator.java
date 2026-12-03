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

package org.apache.hadoop.hive.metastore.directsql;

import com.google.common.collect.ImmutableSet;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.metastore.ColumnType;
import org.apache.hadoop.hive.metastore.DatabaseProduct;
import org.apache.hadoop.hive.metastore.PersistenceManagerProvider;
import org.apache.hadoop.hive.metastore.Warehouse;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.hadoop.hive.metastore.ColumnType.BIGINT_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.ColumnType.CHAR_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.ColumnType.DATE_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.ColumnType.INT_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.ColumnType.SMALLINT_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.ColumnType.STRING_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.ColumnType.TIMESTAMP_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.ColumnType.TINYINT_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.ColumnType.VARCHAR_TYPE_NAME;
import static org.apache.hadoop.hive.metastore.directsql.MetastoreDirectSqlUtils.getFullyQualifiedName;
import static org.apache.hadoop.hive.metastore.utils.StringUtils.normalizeIdentifier;

public class PartitionFilterGenerator extends ExpressionTree.TreeVisitor {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionFilterGenerator.class);

  private final TableName tableName;
  private final List<FieldSchema> partitionKeys;
  private final ExpressionTree.FilterBuilder filterBuffer;
  private final List<Object> params;
  private final List<String> joins;
  private final boolean dbHasJoinCastBug;
  private final String defaultPartName;
  private final DatabaseProduct dbType;
  private final String PARTITION_KEY_VALS, PARTITIONS, DBS, TBLS;

  private PartitionFilterGenerator(TableName tableName,
      List<FieldSchema> partitionKeys, List<Object> params, List<String> joins,
      String defaultPartName, String schema) {
    this.tableName = tableName;
    this.partitionKeys = partitionKeys;
    this.params = params;
    this.joins = joins;
    this.filterBuffer = new ExpressionTree.FilterBuilder(false);
    this.defaultPartName = defaultPartName;
    this.dbType = PersistenceManagerProvider.getDatabaseProduct();
    this.dbHasJoinCastBug = dbType.hasJoinOperationOrderBug();
    this.PARTITION_KEY_VALS = getFullyQualifiedName(schema, "PARTITION_KEY_VALS");
    this.PARTITIONS = getFullyQualifiedName(schema, "PARTITIONS");
    this.DBS = getFullyQualifiedName(schema, "DBS");
    this.TBLS = getFullyQualifiedName(schema, "TBLS");
  }

  /**
   * Generate the ANSI SQL92 filter for the given expression tree
   * @param tableName table name
   * @param partitionKeys partition keys
   * @param params the ordered parameters for the resulting expression
   * @param joins the joins necessary for the resulting expression
   * @return the string representation of the expression tree
   */
  static String generateSqlFilter(TableName tableName,
      List<FieldSchema> partitionKeys, ExpressionTree tree, List<Object> params,
      List<String> joins, String defaultPartName,
      String schema, boolean compactJoins) throws MetaException {
    if (tree == null) {
      // consistent with other APIs like makeExpressionTree, null is returned to indicate that
      // the filter could not pushed down due to parsing issue etc
      return null;
    }
    if (tree.getRoot() == null) {
      return "";
    }
    PartitionFilterGenerator visitor = new PartitionFilterGenerator(tableName, partitionKeys,
        params, joins, defaultPartName, schema);
    tree.accept(visitor);
    if (visitor.filterBuffer.hasError()) {
      LOG.info("Unable to push down SQL filter: " + visitor.filterBuffer.getErrorMessage());
      return null;
    }

    // Some joins might be null (see processNode for LeafNode), clean them up.
    if (compactJoins) {
      for (int i = 0; i < joins.size(); ++i) {
        if (joins.get(i) != null) {
          continue;
        }
        joins.remove(i--);
      }
    }
    return "(" + visitor.filterBuffer.getFilter() + ")";
  }

  @Override
  protected void beginTreeNode(ExpressionTree.TreeNode node) throws MetaException {
    filterBuffer.append(" (");
  }

  @Override
  protected void midTreeNode(ExpressionTree.TreeNode node) throws MetaException {
    filterBuffer.append((node.getAndOr() == ExpressionTree.LogicalOperator.AND) ? " and " : " or ");
  }

  @Override
  protected void endTreeNode(ExpressionTree.TreeNode node) throws MetaException {
    filterBuffer.append(") ");
  }

  @Override
  protected boolean shouldStop() {
    return filterBuffer.hasError();
  }

  private enum FilterType {
    Integral(ImmutableSet.of(TINYINT_TYPE_NAME, SMALLINT_TYPE_NAME, INT_TYPE_NAME, BIGINT_TYPE_NAME), Long.class),
    String(ImmutableSet.of(STRING_TYPE_NAME, CHAR_TYPE_NAME, VARCHAR_TYPE_NAME), String.class),
    Date(ImmutableSet.of(DATE_TYPE_NAME), java.sql.Date.class),
    Timestamp(ImmutableSet.of(TIMESTAMP_TYPE_NAME), java.sql.Timestamp.class),

    Invalid(Collections.emptySet(), Void.class);

    private final Set<String> colTypes;
    private final Class<?> clazz;

    FilterType(Set<String> colTypes, Class<?> clazz) {
      this.colTypes = colTypes;
      this.clazz = clazz;
    }

    public Set<String> getType() {
      return colTypes;
    }

    public Class<?> getClazz() {
      return clazz;
    }

    public static FilterType fromType(String colTypeStr) {
      for (FilterType filterType : FilterType.values()) {
        if (filterType.colTypes.contains(colTypeStr)) {
          return filterType;
        }
      }
      return FilterType.Invalid;
    }

    public static FilterType fromClass(Object value){
      for (FilterType filterType : FilterType.values()) {
        if (filterType.clazz.isInstance(value)) {
          return filterType;
        }
      }
      return FilterType.Invalid;
    }
  }

  @Override
  public void visit(ExpressionTree.LeafNode node) throws MetaException {
    int partColCount = partitionKeys.size();
    int partColIndex = ExpressionTree.LeafNode.getPartColIndexForFilter(node.keyName, partitionKeys, filterBuffer);
    if (filterBuffer.hasError()) {
      return;
    }

    FieldSchema partCol = partitionKeys.get(partColIndex);
    String colTypeStr = ColumnType.getTypeName(partCol.getType());
    FilterType colType = FilterType.fromType(colTypeStr);
    if (colType == FilterType.Invalid) {
      filterBuffer.setError("Filter pushdown not supported for type " + colTypeStr);
      return;
    }
    FilterType valType = FilterType.fromClass(node.value);
    Object nodeValue = node.value;
    if (valType == FilterType.Invalid) {
      filterBuffer.setError("Filter pushdown not supported for value " + node.value.getClass());
      return;
    }

    String nodeValue0 = "?";
    // if Filter.g does date parsing for quoted strings, we'd need to verify there's no
    // type mismatch when string col is filtered by a string that looks like date.
    if (colType == FilterType.Date) {
      try {
        nodeValue = MetaStoreUtils.normalizeDate((String) nodeValue);
        valType = FilterType.Date;
        if (dbType.isPOSTGRES() || dbType.isORACLE()) {
          nodeValue0 = "date '" + nodeValue + "'";
          nodeValue = null;
        }
      } catch (Exception e) {  // do nothing, handled below - types will mismatch
      }
    } else if (colType == FilterType.Timestamp) {
      if (dbType.isDERBY() || dbType.isMYSQL()) {
        filterBuffer.setError("Filter pushdown on timestamp not supported for " + dbType.dbType);
        return;
      }
      try {
        MetaStoreUtils.convertStringToTimestamp((String) nodeValue);
        valType = FilterType.Timestamp;
        if (dbType.isPOSTGRES() || dbType.isORACLE()) {
          nodeValue0 = "timestamp '" + nodeValue + "'";
          nodeValue = null;
        }
      } catch (Exception e) { //nodeValue could be '__HIVE_DEFAULT_PARTITION__'
      }
    }

    boolean isDefaultPartition = (valType == FilterType.String) && defaultPartName.equals(nodeValue);
    if ((colType != valType) && (!isDefaultPartition)) {
      // It's not clear how filtering for e.g. "stringCol > 5" should work (which side is
      // to be coerced?). Let the expression evaluation sort this one out, not metastore.
      filterBuffer.setError("Cannot push down filter for "
          + colTypeStr + " column and value " + nodeValue.getClass());
      return;
    }

    if (joins.isEmpty()) {
      // There's a fixed number of partition cols that we might have filters on. To avoid
      // joining multiple times for one column (if there are several filters on it), we will
      // keep numCols elements in the list, one for each column; we will fill it with nulls,
      // put each join at a corresponding index when necessary, and remove nulls in the end.
      for (int i = 0; i < partColCount; ++i) {
        joins.add(null);
      }
    }
    if (joins.get(partColIndex) == null) {
      joins.set(partColIndex, "inner join " + PARTITION_KEY_VALS + " \"FILTER" + partColIndex
          + "\" on \"FILTER"  + partColIndex + "\".\"PART_ID\" = " + PARTITIONS + ".\"PART_ID\""
          + " and \"FILTER" + partColIndex + "\".\"INTEGER_IDX\" = " + partColIndex);
    }

    // Build the filter and add parameters linearly; we are traversing leaf nodes LTR.
    String tableValue = "\"FILTER" + partColIndex + "\".\"PART_KEY_VAL\"";

    if (node.isReverseOrder && nodeValue != null) {
      params.add(nodeValue);
    }
    String tableColumn = tableValue;
    if ((colType != FilterType.String) && (!isDefaultPartition)) {
      // The underlying database field is varchar, we need to compare numbers.
      tableValue = castValue(colTypeStr, tableValue);

      // Workaround for HIVE_DEFAULT_PARTITION - ignore it like JDO does, for now.
      String tableValue0 = tableValue;
      tableValue = "(case when " + tableColumn + " <> ?";
      params.add(defaultPartName);

      if (dbHasJoinCastBug) {
        // This is a workaround for DERBY-6358 and Oracle bug; it is pretty horrible.
        // The join predicates are repeated as well, since the cast may be evaluated on a partially
        // joined row (e.g. TBLS matching this table, but PARTITIONS belonging to another table).
        tableValue += (" and " + TBLS + ".\"TBL_NAME\" = ? and " + DBS + ".\"NAME\" = ? and "
            + DBS + ".\"CTLG_NAME\" = ? and "
            + PARTITIONS + ".\"TBL_ID\" = " + TBLS + ".\"TBL_ID\" and "
            + TBLS + ".\"DB_ID\" = " + DBS + ".\"DB_ID\" and "
            + "\"FILTER" + partColIndex + "\".\"PART_ID\" = " + PARTITIONS + ".\"PART_ID\" and "
            + "\"FILTER" + partColIndex + "\".\"INTEGER_IDX\" = " + partColIndex);
        params.add(normalizeIdentifier(tableName.getTable()));
        params.add(normalizeIdentifier(tableName.getDb()));
        params.add(normalizeIdentifier(tableName.getCat()));
      }
      tableValue += " then " + tableValue0 + " else null end)";
    }

    if (!node.isReverseOrder && nodeValue != null) {
      params.add(nodeValue);
    }

    // The following syntax is required for using LIKE clause wildcards '_' and '%' as literals.
    if (node.operator == ExpressionTree.Operator.LIKE) {
      nodeValue0 = nodeValue0 + " ESCAPE '\\' ";
    }
    String filter = node.isReverseOrder
        ? nodeValue0 + " " + node.operator.getSqlOp() + " " + tableValue
        : tableValue + " " + node.operator.getSqlOp() + " " + nodeValue0;
    // For equals and not-equals filter, we can add partition name filter to improve performance.
    boolean isOpEquals = ExpressionTree.Operator.isEqualOperator(node.operator);
    boolean isOpNotEqual = ExpressionTree.Operator.isNotEqualOperator(node.operator);
    String nodeValueStr = node.value.toString();
    if (StringUtils.isNotEmpty(nodeValueStr) && (isOpEquals || isOpNotEqual)) {
      Map<String, String> partKeyToVal = new HashMap<>();
      partKeyToVal.put(partCol.getName(), nodeValueStr);
      String escapedNameFragment = Warehouse.makePartName(partKeyToVal, false);
      if (colType == FilterType.Date) {
        // Some engines like Pig will record both date and time values, in which case we need
        // match PART_NAME by like clause.
        escapedNameFragment += "%";
      }
      if (colType != FilterType.Date && partColCount == 1) {
        // Case where partition column type is not date and there is no other partition columns
        params.add(escapedNameFragment);
        filter += " and " + PARTITIONS + ".\"PART_NAME\"" + (isOpEquals ? " =? " : " !=? ");
      } else {
        if (partColCount == 1) {
          // Case where partition column type is date and there is no other partition columns
          params.add(escapedNameFragment);
        } else if (partColIndex + 1 == partColCount) {
          // Case where the partition column is at the end of the name.
          params.add("%/" + escapedNameFragment);
        } else if (partColIndex == 0) {
          // Case where the partition column is at the beginning of the name.
          params.add(escapedNameFragment + "/%");
        } else {
          // Case where the partition column is in the middle of the name.
          params.add("%/" + escapedNameFragment + "/%");
        }
        filter += " and " + PARTITIONS + ".\"PART_NAME\"" + (isOpEquals ? " like ? " : " not like ? ");
      }
    }

    filterBuffer.append("(" + filter + ")");
  }


  static String castValue(String colType, String value) {
    DatabaseProduct dbType = PersistenceManagerProvider.getDatabaseProduct();
    FilterType type = FilterType.fromType(colType);
    if (type == PartitionFilterGenerator.FilterType.Date) {
      value = dbType.toDate(value);
    } else if (type == PartitionFilterGenerator.FilterType.Timestamp) {
      value = dbType.toTimestamp(value);
    } else if (type == PartitionFilterGenerator.FilterType.Integral) {
      value = "CAST(" + value + " AS decimal(21,0))";
    }
    return value;
  }
}
