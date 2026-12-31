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
import org.apache.hadoop.hive.serde2.geospatial.WkbValidator;
import org.apache.hadoop.hive.serde2.objectinspector.ConstantObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector.PrimitiveCategory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.BinaryObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorUtils;
import org.apache.hadoop.hive.serde2.typeinfo.GeometryTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.io.BytesWritable;
import org.locationtech.jts.geom.Geometry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Description(name = "ST_GeomFromWKB",
    value = "_FUNC_(wkb[, wkid]) - construct an ST_Geometry from OGC well-known binary\n"
        + "_FUNC_(wkb, crs) - construct a GEOMETRY value in the given coordinate reference system from OGC "
        + "well-known binary",
    extended = "With an optional integer spatial reference id, the result is the binary geometry used by the other "
        + "ST_ functions. With a constant string coordinate reference system, such as 'OGC:CRS84' or 'EPSG:3857', "
        + "the result has the type GEOMETRY('<crs>'). The value must be valid ISO WKB and is stored unchanged; "
        + "coordinates are not transformed.\n"
        + "Example:\n"
        + "  SELECT _FUNC_(ST_AsBinary(ST_GeomFromText('linestring (1 0, 2 3)'))) FROM src LIMIT 1;  -- constructs ST_Linestring\n"
        + "  SELECT _FUNC_(ST_AsBinary(ST_GeomFromText('multipoint ((1 0), (2 3))'))) FROM src LIMIT 1;"
        + "  -- constructs ST_MultiPoint\n"
        + "  SELECT _FUNC_(ST_AsBinary(ST_Point(1, 2)), 'EPSG:4326') FROM src LIMIT 1;  -- GEOMETRY('EPSG:4326')\n")
//@HivePdkUnitTests(
//	cases = {
//		@HivePdkUnitTest(
//			query = "select ST_GeometryType(ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('point (10.02 20.01)')))) from onerow",
//			result = "ST_POINT"
//			),
//		@HivePdkUnitTest(
//			query = "select ST_Equals(ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('point (10.02 20.01)'))),ST_GeomFromText('point (10.02 20.01)')) from onerow",
//			result = "true"
//			),
//		@HivePdkUnitTest(
//			query = "select ST_GeometryType(ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('linestring (10 10, 20 20)')))) from onerow",
//			result = "ST_LINESTRING"
//			),
//		@HivePdkUnitTest(
//			query = "select ST_Equals(ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('linestring (10 10, 20 20)'))), ST_GeomFromText('linestring (10 10, 20 20)')) from onerow",
//			result = "true"
//			),
//		@HivePdkUnitTest(
//			query = "select ST_GeometryType(ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('polygon ((0 0, 0 10, 10 10, 0 0))')))) from onerow",
//			result = "ST_POLYGON"
//			),
//		@HivePdkUnitTest(
//			query = "select ST_Equals(ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('polygon ((0 0, 0 10, 10 10, 0 0))'))), ST_GeomFromText('polygon ((0 0, 0 10, 10 10, 0 0))')) from onerow",
//			result = "true"
//			),
//		@HivePdkUnitTest(
//			query = "select ST_GeometryType(ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('MULTIPOINT ((10 40), (40 30), (20 20), (30 10))')))) from onerow",
//			result = "ST_MULTIPOINT"
//			)
//		}
//	)

public class ST_GeomFromWKB extends GenericUDF {

  static final Logger LOG = LoggerFactory.getLogger(ST_GeomFromWKB.class.getName());

  private transient BinaryObjectInspector wkbOI;
  private transient PrimitiveObjectInspector wkidOI;
  private transient GeometryTypeInfo geometryTypeInfo;
  private transient BytesWritable geometry;

  @Override
  public ObjectInspector initialize(ObjectInspector[] arguments) throws UDFArgumentException {
    if (arguments.length < 1 || arguments.length > 2) {
      throw new UDFArgumentLengthException("ST_GeomFromWKB takes one or two arguments");
    }
    switch (primitiveCategory(arguments, 0)) {
      case BINARY:
        wkbOI = (BinaryObjectInspector) arguments[0];
        break;
      case VOID:
        wkbOI = null;
        break;
      default:
        throw new UDFArgumentTypeException(0, "The first argument of ST_GeomFromWKB must be binary WKB, but got "
            + arguments[0].getTypeName());
    }
    wkidOI = null;
    geometryTypeInfo = null;
    if (arguments.length == 1) {
      return GeometryUtils.geometryTransportObjectInspector;
    }

    switch (primitiveCategory(arguments, 1)) {
      case STRING, VARCHAR, CHAR:
        return initializeGeometry(arguments[1]);
      case BYTE, SHORT, INT:
        wkidOI = (PrimitiveObjectInspector) arguments[1];
        return GeometryUtils.geometryTransportObjectInspector;
      case VOID:
        wkbOI = null;
        return GeometryUtils.geometryTransportObjectInspector;
      default:
        throw new UDFArgumentTypeException(1, "The second argument of ST_GeomFromWKB must be an integer spatial "
            + "reference id or a constant string coordinate reference system, but got " + arguments[1].getTypeName());
    }
  }

  private ObjectInspector initializeGeometry(ObjectInspector crsOI) throws UDFArgumentException {
    Object crs = crsOI instanceof ConstantObjectInspector constantOI ? constantOI.getWritableConstantValue() : null;
    if (crs == null) {
      throw new UDFArgumentTypeException(1,
          "The coordinate reference system argument of ST_GeomFromWKB must be a constant, non-NULL string");
    }
    try {
      geometryTypeInfo = TypeInfoFactory.getGeometryTypeInfo(
          PrimitiveObjectInspectorUtils.getString(crs, (PrimitiveObjectInspector) crsOI));
    } catch (IllegalArgumentException e) {
      throw new UDFArgumentTypeException(1, e.getMessage());
    }
    geometry = new BytesWritable();
    return PrimitiveObjectInspectorFactory.getPrimitiveWritableObjectInspector(geometryTypeInfo);
  }

  private static PrimitiveCategory primitiveCategory(ObjectInspector[] arguments, int i)
      throws UDFArgumentTypeException {
    if (!(arguments[i] instanceof PrimitiveObjectInspector primitiveOI)) {
      throw new UDFArgumentTypeException(i, "ST_GeomFromWKB takes only primitive arguments, but got "
          + arguments[i].getTypeName());
    }
    return primitiveOI.getPrimitiveCategory();
  }

  @Override
  public Object evaluate(DeferredObject[] arguments) throws HiveException {
    BytesWritable wkb = wkbOI == null ? null : wkbOI.getPrimitiveWritableObject(arguments[0].get());
    if (wkb == null) {
      return null;
    }
    if (geometryTypeInfo != null) {
      try {
        WkbValidator.validate(wkb.getBytes(), 0, wkb.getLength());
      } catch (IllegalArgumentException e) {
        throw new HiveException("ST_GeomFromWKB cannot create " + geometryTypeInfo.getQualifiedName() + ": "
            + e.getMessage(), e);
      }
      geometry.set(wkb.getBytes(), 0, wkb.getLength());
      return geometry;
    }

    int wkid = GeometryUtils.WKID_UNKNOWN;
    if (wkidOI != null) {
      Object wkidObject = arguments[1].get();
      if (wkidObject == null) {
        return null;
      }
      wkid = PrimitiveObjectInspectorUtils.getInt(wkidObject, wkidOI);
    }
    try {
      Geometry geom = GeometryUtils.wkbReader().read(wkb.copyBytes());
      if (wkid != GeometryUtils.WKID_UNKNOWN) {
        geom.setSRID(wkid);
      }
      return GeometryUtils.geometryToEsriShapeBytesWritable(geom);
    } catch (Exception e) {  // IllegalArgumentException, GeometryException
      LogUtils.Log_InternalError(LOG, "ST_GeomFromWKB: " + e);
      return null;
    }
  }

  @Override
  public String getDisplayString(String[] children) {
    return getStandardDisplayString("ST_GeomFromWKB", children);
  }
}
