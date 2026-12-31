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
package org.apache.hadoop.hive.ql.udf.esri;

import org.apache.hadoop.hive.ql.exec.Description;
import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.exec.UDFArgumentLengthException;
import org.apache.hadoop.hive.ql.exec.UDFArgumentTypeException;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.BinaryObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.io.BytesWritable;
import org.locationtech.jts.geom.Geometry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Description(name = "ST_AsBinary",
    value = "_FUNC_(geometry) - return Well-Known Binary (WKB) representation of geometry\n",
    extended = "The argument is either the binary geometry used by the other ST_ functions or a GEOMETRY value, "
        + "whose WKB is returned unchanged.\n"
        + "Example:\n" + "  SELECT _FUNC_(ST_Point(1, 2)) FROM onerow; -- WKB representation of POINT (1 2)\n")
//@HivePdkUnitTests(
//	cases = {
//		@HivePdkUnitTest(
//			query = "select ST_GeometryType(ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('linestring (10 40, 40 30)')))) from onerow",
//			result = "ST_LINESTRING"
//			)
//		}
//	)

public class ST_AsBinary extends GenericUDF {

  static final Logger LOG = LoggerFactory.getLogger(ST_AsBinary.class.getName());

  private transient BinaryObjectInspector geometryOI;
  private transient boolean isGeometryType;
  private transient BytesWritable wkb;

  @Override
  public ObjectInspector initialize(ObjectInspector[] arguments) throws UDFArgumentException {
    if (arguments.length != 1) {
      throw new UDFArgumentLengthException("ST_AsBinary takes exactly one argument");
    }
    if (!(arguments[0] instanceof PrimitiveObjectInspector primitiveOI)) {
      throw new UDFArgumentTypeException(0, "ST_AsBinary takes a binary or geometry argument, but got "
          + arguments[0].getTypeName());
    }
    switch (primitiveOI.getPrimitiveCategory()) {
      case BINARY, GEOMETRY:
        geometryOI = (BinaryObjectInspector) primitiveOI;
        isGeometryType = primitiveOI.getPrimitiveCategory() == PrimitiveObjectInspector.PrimitiveCategory.GEOMETRY;
        break;
      case VOID:
        geometryOI = null;
        break;
      default:
        throw new UDFArgumentTypeException(0, "ST_AsBinary takes a binary or geometry argument, but got "
            + arguments[0].getTypeName());
    }
    wkb = new BytesWritable();
    return PrimitiveObjectInspectorFactory.writableBinaryObjectInspector;
  }

  @Override
  public Object evaluate(DeferredObject[] arguments) throws HiveException {
    BytesWritable geomref = geometryOI == null ? null : geometryOI.getPrimitiveWritableObject(arguments[0].get());
    if (isGeometryType) {
      if (geomref == null) {
        return null;
      }
      wkb.set(geomref.getBytes(), 0, geomref.getLength());
      return wkb;
    }
    if (geomref == null || geomref.getLength() == 0) {
      LogUtils.Log_ArgumentsNull(LOG);
      return null;
    }

    Geometry geom = GeometryUtils.geometryFromEsriShape(geomref);
    if (geom == null) {
      LogUtils.Log_ArgumentsNull(LOG);
      return null;
    }

    try {
      byte[] byteArr = GeometryUtils.wkbWriterFor(geom).write(geom);
      return new BytesWritable(byteArr);
    } catch (Exception e) {
      LogUtils.Log_InternalError(LOG, "ST_AsBinary: " + e);
      return null;
    }
  }

  @Override
  public String getDisplayString(String[] children) {
    return getStandardDisplayString("ST_AsBinary", children);
  }
}
