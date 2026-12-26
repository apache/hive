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

package org.apache.hadoop.hive.ql.metadata;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.OptionalInt;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.classification.InterfaceAudience;
import org.apache.hadoop.hive.ql.exec.ColumnInfo;
import org.apache.hadoop.hive.ql.io.RecordIdentifier;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;

@InterfaceAudience.Private
public enum VirtualColumn {
  FILENAME("INPUT__FILE__NAME", TypeInfoFactory.stringTypeInfo),
  BLOCKOFFSET("BLOCK__OFFSET__INSIDE__FILE", TypeInfoFactory.longTypeInfo),
  RAWDATASIZE("RAW__DATA__SIZE", TypeInfoFactory.longTypeInfo),
  /**
   * {@link org.apache.hadoop.hive.ql.io.RecordIdentifier}
   */
  ROWID("ROW__ID", RecordIdentifier.StructInfo.typeInfo, true, RecordIdentifier.StructInfo.oi),
  ROWISDELETED("ROW__IS__DELETED", TypeInfoFactory.booleanTypeInfo),
  PARTITION_SPEC_ID("PARTITION__SPEC__ID", TypeInfoFactory.intTypeInfo),
  PARTITION_KEY("PARTITION__KEY", TypeInfoFactory.binaryTypeInfo, 8),
  FILE_PATH("FILE__PATH", TypeInfoFactory.stringTypeInfo),
  ROW_POSITION("ROW__POSITION", TypeInfoFactory.longTypeInfo),
  SNAPSHOT_ID("SNAPSHOT__ID", TypeInfoFactory.longTypeInfo),
  PARTITION_NAME("PARTITION__NAME", TypeInfoFactory.stringTypeInfo),
  /**
   * Iceberg v3 row lineage. {@code _row_id} and {@code _last_updated_sequence_number} are the
   * metadata column names Iceberg and Spark expose to queries.
   */
  ROW_LINEAGE_ID("ROW__LINEAGE__ID", TypeInfoFactory.longTypeInfo, "_row_id"),
  LAST_UPDATED_SEQUENCE_NUMBER("LAST__UPDATED__SEQUENCE__NUMBER", TypeInfoFactory.longTypeInfo,
      "_last_updated_sequence_number"),

  /**
   * GROUPINGID is used with GROUP BY GROUPINGS SETS, ROLLUP and CUBE.
   * It composes a bit vector with the "0" and "1" values for every
   * column which is GROUP BY section. "1" is for a row in the result
   * set if that column has been aggregated in that row. Otherwise the
   * value is "0".  Returns the decimal representation of the bit vector.
   */
  GROUPINGID("GROUPING__ID", TypeInfoFactory.longTypeInfo);

  public static final ImmutableSet<String> VIRTUAL_COLUMN_NAMES =
      ImmutableSet.of(FILENAME.getName(), BLOCKOFFSET.getName(),
          RAWDATASIZE.getName(), GROUPINGID.getName(), ROWID.getName(), ROWISDELETED.getName(),
          PARTITION_SPEC_ID.getName(), PARTITION_KEY.getName(), FILE_PATH.getName(), ROW_POSITION.getName(),
          PARTITION_NAME.getName(), ROW_LINEAGE_ID.getName(),
          LAST_UPDATED_SEQUENCE_NUMBER.getName());

  /**
   * Query names that resolve to a virtual column, such as Iceberg's {@code _row_id}.
   */
  public static final ImmutableSet<String> VIRTUAL_COLUMN_ALIASES = getAliasNames();

  public static final ImmutableMap<String, VirtualColumn> VIRTUAL_COLUMN_NAME_MAP =
       new ImmutableMap.Builder<String, VirtualColumn>().putAll(getColumnNameMap()).build();

  private static ImmutableSet<String> getAliasNames() {
    ImmutableSet.Builder<String> aliases = ImmutableSet.builder();
    for (VirtualColumn virtualColumn : values()) {
      aliases.addAll(virtualColumn.getAliases());
    }
    return aliases.build();
  }

  private static Map<String, VirtualColumn> getColumnNameMap() {
    Map<String, VirtualColumn> map = new HashMap<String, VirtualColumn>();
    for (VirtualColumn virtualColumn : values()) {
      map.put(virtualColumn.name, virtualColumn);
    }
    return map;
  }

  private final String name;
  private final TypeInfo typeInfo;
  private final boolean isHidden;
  private final ObjectInspector oi;
  private final int avgLength;
  private final ImmutableList<String> aliases;

  VirtualColumn(String name, PrimitiveTypeInfo typeInfo) {
    this(name, typeInfo, 0);
  }

  VirtualColumn(String name, PrimitiveTypeInfo typeInfo, int avgLength) {
    this(name, typeInfo, true,
        PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(typeInfo), avgLength);
  }

  VirtualColumn(String name, PrimitiveTypeInfo typeInfo, String... aliases) {
    this(name, typeInfo, true,
        PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(typeInfo), 0,
        ImmutableList.copyOf(aliases));
  }

  VirtualColumn(String name, TypeInfo typeInfo, boolean isHidden, ObjectInspector oi) {
    this(name, typeInfo, isHidden, oi, 0);
  }

  VirtualColumn(String name, TypeInfo typeInfo, boolean isHidden, ObjectInspector oi, int avgLength) {
    this(name, typeInfo, isHidden, oi, avgLength, ImmutableList.of());
  }

  VirtualColumn(String name, TypeInfo typeInfo, boolean isHidden, ObjectInspector oi, int avgLength,
      ImmutableList<String> aliases) {
    this.name = name;
    this.typeInfo = typeInfo;
    this.isHidden = isHidden;
    this.oi = oi;
    this.avgLength = avgLength;
    this.aliases = aliases;
  }

  /**
   * The estimated average size in bytes of this variable-length column, for when it has no column statistics. Empty
   * if the column is sized like any other of its type.
   */
  public OptionalInt getAvgLength() {
    return avgLength > 0 ? OptionalInt.of(avgLength) : OptionalInt.empty();
  }

  public static List<VirtualColumn> getStatsRegistry(Configuration conf) {
    List<VirtualColumn> l = new ArrayList<VirtualColumn>();
    l.add(RAWDATASIZE);
    return l;
  }

  public static List<VirtualColumn> getRegistry() {
    ArrayList<VirtualColumn> l = new ArrayList<VirtualColumn>();
    l.add(BLOCKOFFSET);
    l.add(FILENAME);
    l.add(ROWID);
    l.add(ROWISDELETED);

    return l;
  }

  public TypeInfo getTypeInfo() {
    return typeInfo;
  }

  public String getName() {
    return this.name;
  }

  /**
   * Additional names that resolve to this column during semantic analysis. They are not a second
   * physical column, expressions still read {@link #getName()}.
   */
  public ImmutableList<String> getAliases() {
    return aliases;
  }

  public boolean isHidden() {
    return isHidden;
  }

  public boolean getIsHidden() {
    return isHidden;
  }

  public ObjectInspector getObjectInspector() {
    return oi;
  }

  public static Collection<String> removeVirtualColumns(final Collection<String> columns) {
    Iterables.removeAll(columns, VIRTUAL_COLUMN_NAMES);
    return columns;
  }

  public static List<TypeInfo> removeVirtualColumnTypes(final List<String> columnNames,
      final List<TypeInfo> columnTypes) {
    if (columnNames.size() != columnTypes.size()) {
      throw new IllegalArgumentException("Number of column names in configuration " +
          columnNames.size() + " differs from column types " + columnTypes.size());
    }

    int i = 0;
    ListIterator<TypeInfo> it = columnTypes.listIterator();
    while(it.hasNext()) {
      it.next();
      if (VIRTUAL_COLUMN_NAMES.contains(columnNames.get(i))) {
        it.remove();
      }
      ++i;
    }
    return columnTypes;
  }

  public static StructObjectInspector getVCSObjectInspector(List<VirtualColumn> vcs) {
    List<String> names = new ArrayList<String>(vcs.size());
    List<ObjectInspector> inspectors = new ArrayList<ObjectInspector>(vcs.size());
    for (VirtualColumn vc : vcs) {
      names.add(vc.getName());
      inspectors.add(vc.oi);
    }
    return ObjectInspectorFactory.getStandardStructObjectInspector(names, inspectors);
  }

  public static boolean isVirtualColumnBasedOnAlias(ColumnInfo column) {
    // Not using method column.getIsVirtualCol() because partitioning columns
    // are also treated as virtual columns in ColumnInfo.
    if (column.getAlias() != null
        && VirtualColumn.VIRTUAL_COLUMN_NAMES.contains(column.getAlias().toUpperCase())) {
      return true;
    }
    return false;
  }

  /**
   * Whether the expression reads a virtual column. No virtual column is a column of the table's data, so a storage
   * handler cannot evaluate a predicate that reads one.
   */
  public static boolean containsVirtualColumn(ExprNodeDesc expr) {
    List<String> cols = expr.getCols();
    return cols != null && cols.stream().anyMatch(VIRTUAL_COLUMN_NAME_MAP::containsKey);
  }
}
