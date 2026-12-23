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
package org.apache.hadoop.hive.metastore;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree.LeafNode;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree.LogicalOperator;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree.Operator;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree.TreeNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies a parsed partition filter to partition names inside the Metastore. Used for plain-text filters from
 * clients that cannot prune themselves, such as an older HiveServer2 {@code MSCK}. Quoted numeric literals compare
 * as numbers, so {@code (year='2024')} matches an integer partition key.
 */
public final class PartitionNameFilter {
  private static final Logger log = LoggerFactory.getLogger(PartitionNameFilter.class);

  private PartitionNameFilter() {
  }

  /**
   * Drops names that do not match {@code tree}, preserving the order of the names that remain.
   * @return false. Every name is decided, so the caller has no unknown partitions.
   */
  public static boolean retain(List<FieldSchema> partColumns, ExpressionTree tree, String defaultPartitionName,
      List<String> partitionNames) throws MetaException {
    if (tree == null || tree.getRoot() == null || partitionNames == null || partitionNames.isEmpty()) {
      return false;
    }
    NameFilterVisitor visitor = new NameFilterVisitor(partColumns, defaultPartitionName);
    Iterator<String> names = partitionNames.iterator();
    while (names.hasNext()) {
      Map<String, String> spec = Warehouse.makeSpecFromName(names.next())
          .entrySet()
          .stream().collect(Collectors.toMap(k -> k.getKey().toLowerCase(), Map.Entry::getValue));
      if (!visitor.matches(tree, spec)) {
        names.remove();
      }
    }
    return false;
  }

  /**
   * One pass of {@link ExpressionTree.TreeVisitor} per partition name. A leaf pushes its comparison, and the end of
   * an AND/OR node combines the two values already pushed for its children.
   */
  private static final class NameFilterVisitor extends ExpressionTree.TreeVisitor {
    private final List<FieldSchema> partColumns;
    private final String defaultPartitionName;
    private final Deque<Boolean> results = new ArrayDeque<>();
    private Map<String, String> spec;

    private NameFilterVisitor(List<FieldSchema> partColumns, String defaultPartitionName) {
      this.partColumns = partColumns;
      this.defaultPartitionName = defaultPartitionName;
    }

    private boolean matches(ExpressionTree tree, Map<String, String> spec) throws MetaException {
      this.spec = spec;
      results.clear();
      tree.accept(this);
      return !results.isEmpty() && results.pop();
    }

    @Override
    protected void visit(LeafNode leaf) throws MetaException {
      results.push(eval(leaf));
    }

    @Override
    protected void endTreeNode(TreeNode node) {
      boolean right = results.pop();
      boolean left = results.pop();
      results.push(node.getAndOr() == LogicalOperator.OR ? (left || right) : (left && right));
    }

    private boolean eval(LeafNode leaf) throws MetaException {
      FieldSchema column = findColumn(partColumns, leaf.keyName);
      String partValue = spec.get(column.getName());
      Object value = leaf.value;
      if (partValue == null || partValue.equals(defaultPartitionName)) {
        return leaf.operator == Operator.EQUALS && constantIsDefault(value, defaultPartitionName);
      }
      int cmp = compare(column.getType(), partValue, value);
      if (leaf.isReverseOrder) {
        cmp = -cmp;
      }
      return switch (leaf.operator) {
        case EQUALS -> cmp == 0;
        case NOTEQUALS, NOTEQUALS2 -> cmp != 0;
        case GREATERTHAN -> cmp > 0;
        case LESSTHAN -> cmp < 0;
        case GREATERTHANOREQUALTO -> cmp >= 0;
        case LESSTHANOREQUALTO -> cmp <= 0;
        default -> throw new MetaException("Unsupported partition filter operator " + leaf.operator);
      };
    }
  }

  private static FieldSchema findColumn(List<FieldSchema> partColumns, String keyName) throws MetaException {
    for (FieldSchema column : partColumns) {
      if (column.getName().equalsIgnoreCase(keyName)) {
        return column;
      }
    }
    throw new MetaException("Specified key <" + keyName + "> is not a partitioning key for the table");
  }

  private static boolean constantIsDefault(Object constant, String defaultPartitionName) {
    return defaultPartitionName != null && defaultPartitionName.equals(String.valueOf(constant));
  }

  private static int compare(String columnType, String partValue, Object constant) {
    String expected = constant == null ? "" : String.valueOf(constant);
    String type = ColumnType.getTypeName(columnType);
    if (ColumnType.NumericTypes.contains(type)) {
      try {
        return new BigDecimal(partValue).compareTo(new BigDecimal(expected));
      } catch (NumberFormatException ignored) {
        // The stored value is not numeric. Compare the text.
      }
    }
    return partValue.compareTo(expected);
  }
}
