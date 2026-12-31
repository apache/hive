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

package org.apache.hadoop.hive.ql.udf.generic;

import java.io.Serializable;

import org.apache.hadoop.hive.ql.exec.Description;
import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.udf.SettableUDF;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorConverter.BinaryConverter;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.SettableBinaryObjectInspector;
import org.apache.hadoop.hive.serde2.typeinfo.GeometryTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;

import com.google.common.base.Preconditions;

@Description(name = "geometry",
    value = "CAST(<value> AS GEOMETRY[('<crs>')]) - Converts NULL or a geometry value to a geometry type.",
    extended = "Only NULL and geometry values with the same coordinate reference system can be cast to geometry; "
        + "the coordinate reference system defaults to OGC:CRS84. To build a geometry from well-known binary (WKB) "
        + "use ST_GeomFromWKB(<wkb>, '<crs>'), and to get the WKB of a geometry use ST_AsBinary(<geometry>).\n"
        + "Example:\n"
        + "  > SELECT CAST(NULL AS GEOMETRY('EPSG:4326'));")
public class GenericUDFToGeometry extends GenericUDF implements SettableUDF, Serializable {
  private static final long serialVersionUID = 1L;

  private transient BinaryConverter converter;

  // The geometry type info needs to be set prior to initialization,
  // and must be preserved when the plan is serialized to other processes.
  private GeometryTypeInfo typeInfo = TypeInfoFactory.geometryTypeInfo;

  @Override
  public ObjectInspector initialize(ObjectInspector[] arguments) throws UDFArgumentException {
    if (arguments.length != 1) {
      throw new UDFArgumentException("GEOMETRY cast requires a value argument");
    }
    if (!(arguments[0] instanceof PrimitiveObjectInspector argumentOI)) {
      throw new UDFArgumentException("The function GEOMETRY takes only primitive types");
    }
    switch (argumentOI.getPrimitiveCategory()) {
      case GEOMETRY:
        if (!typeInfo.equals(argumentOI.getTypeInfo())) {
          throw new UDFArgumentException("Cannot cast " + argumentOI.getTypeName() + " to "
              + typeInfo.getQualifiedName() + ": the coordinate reference systems differ. Casting does not "
              + "transform coordinates; to relabel the CRS use ST_GeomFromWKB(ST_AsBinary(value), '"
              + typeInfo.getCrs() + "')");
        }
        break;
      case VOID:
        break;
      default:
        throw new UDFArgumentException("Cannot convert " + argumentOI.getTypeName() + " to "
            + typeInfo.getQualifiedName() + ": use ST_GeomFromWKB(<wkb>, '" + typeInfo.getCrs()
            + "') to build a geometry from well-known binary (WKB). Convert hex-encoded WKB with unhex() and WKT "
            + "with ST_AsBinary(ST_GeomFromText(...)) first");
    }

    SettableBinaryObjectInspector outputOI = (SettableBinaryObjectInspector)
        PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(typeInfo);
    converter = new BinaryConverter(argumentOI, outputOI);
    return outputOI;
  }

  @Override
  public Object evaluate(DeferredObject[] arguments) throws HiveException {
    Object o0 = arguments[0].get();
    if (o0 == null) {
      return null;
    }
    return converter.convert(o0);
  }

  @Override
  public String getDisplayString(String[] children) {
    Preconditions.checkArgument(children.length == 1);
    return "CAST( " + children[0] + " AS " + typeInfo.getQualifiedName() + ")";
  }

  @Override
  public void setTypeInfo(TypeInfo typeInfo) throws UDFArgumentException {
    this.typeInfo = (GeometryTypeInfo) typeInfo;
  }

  @Override
  public TypeInfo getTypeInfo() {
    return typeInfo;
  }
}
