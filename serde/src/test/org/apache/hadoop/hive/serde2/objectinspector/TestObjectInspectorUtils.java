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
package org.apache.hadoop.hive.serde2.objectinspector;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;



import org.apache.hadoop.hive.common.type.Date;
import org.apache.hadoop.hive.common.type.Timestamp;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector.Category;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.thrift.test.Complex;
import org.apache.hadoop.hive.serde2.thrift.test.IntString;
import org.apache.hadoop.io.BytesWritable;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import org.junit.Test;

/**
 * TestObjectInspectorUtils.
 *
 */
public class TestObjectInspectorUtils {

  @Test
  public void testCompareFloatingNumberSignedZero() {
    PrimitiveObjectInspector doubleOI = PrimitiveObjectInspectorFactory
        .getPrimitiveJavaObjectInspector(PrimitiveObjectInspector.PrimitiveCategory.DOUBLE);

    Double d1 = Double.valueOf("0.0");
    Double d2 = Double.valueOf("-0.0");
    assertEquals(0, ObjectInspectorUtils.compare(d1, doubleOI, d2, doubleOI));
    assertEquals(0, ObjectInspectorUtils.compare(d2, doubleOI, d1, doubleOI));
    assertEquals(0, ObjectInspectorUtils.compare(d1, doubleOI, d1, doubleOI));
    assertEquals(0, ObjectInspectorUtils.compare(d2, doubleOI, d2, doubleOI));

    PrimitiveObjectInspector floatOI = PrimitiveObjectInspectorFactory
        .getPrimitiveJavaObjectInspector(PrimitiveObjectInspector.PrimitiveCategory.FLOAT);

    Float f1 = Float.valueOf("0.0");
    Float f2 = Float.valueOf("-0.0");
    assertEquals(0, ObjectInspectorUtils.compare(f1, floatOI, f2, floatOI));
    assertEquals(0, ObjectInspectorUtils.compare(f2, floatOI, f1, floatOI));
    assertEquals(0, ObjectInspectorUtils.compare(f1, floatOI, f1, floatOI));
    assertEquals(0, ObjectInspectorUtils.compare(f2, floatOI, f2, floatOI));
  }

  @Test
  public void testObjectInspectorUtils() throws Throwable {
    try {
      ObjectInspector oi1 = ObjectInspectorFactory
          .getReflectionObjectInspector(Complex.class,
          ObjectInspectorFactory.ObjectInspectorOptions.THRIFT);

      // metadata
      assertEquals(Category.STRUCT, oi1.getCategory());
      // standard ObjectInspector
      StructObjectInspector soi = (StructObjectInspector) ObjectInspectorUtils
          .getStandardObjectInspector(oi1);
      List<? extends StructField> fields = soi.getAllStructFieldRefs();
      assertEquals(10, fields.size());
      assertEquals(fields.get(0), soi.getStructFieldRef("aint"));

      // null
      for (int i = 0; i < fields.size(); i++) {
        assertNull(soi.getStructFieldData(null, fields.get(i)));
      }

      // real object
      Complex cc = new Complex();
      cc.setAint(1);
      cc.setAString("test");
      List<Integer> c2 = Arrays.asList(new Integer[] {1, 2, 3});
      cc.setLint(c2);
      List<String> c3 = Arrays.asList(new String[] {"one", "two"});
      cc.setLString(c3);
      List<IntString> c4 = new ArrayList<IntString>();
      cc.setLintString(c4);
      cc.setMStringString(null);
      // standard object
      Object c = ObjectInspectorUtils.copyToStandardObject(cc, oi1);

      assertEquals(1, soi.getStructFieldData(c, fields.get(0)));
      assertEquals("test", soi.getStructFieldData(c, fields.get(1)));
      assertEquals(c2, soi.getStructFieldData(c, fields.get(2)));
      assertEquals(c3, soi.getStructFieldData(c, fields.get(3)));
      assertEquals(c4, soi.getStructFieldData(c, fields.get(4)));
      assertNull(soi.getStructFieldData(c, fields.get(5)));
      ArrayList<Object> cfields = new ArrayList<Object>();
      for (int i = 0; i < 10; i++) {
        cfields.add(soi.getStructFieldData(c, fields.get(i)));
      }
      assertEquals(cfields, soi.getStructFieldsDataAsList(c));

      // sub fields
      assertEquals(PrimitiveObjectInspectorFactory.javaIntObjectInspector,
          fields.get(0).getFieldObjectInspector());
      assertEquals(PrimitiveObjectInspectorFactory.javaStringObjectInspector,
          fields.get(1).getFieldObjectInspector());
      assertEquals(
          ObjectInspectorFactory
          .getStandardListObjectInspector(PrimitiveObjectInspectorFactory.javaIntObjectInspector),
          fields.get(2).getFieldObjectInspector());
      assertEquals(
          ObjectInspectorFactory
              .getStandardListObjectInspector(PrimitiveObjectInspectorFactory.javaStringObjectInspector),
          fields.get(3).getFieldObjectInspector());
      assertEquals(ObjectInspectorUtils
          .getStandardObjectInspector(ObjectInspectorFactory
          .getStandardListObjectInspector(ObjectInspectorFactory
          .getReflectionObjectInspector(IntString.class,
          ObjectInspectorFactory.ObjectInspectorOptions.THRIFT))),
          fields.get(4).getFieldObjectInspector());
      assertEquals(ObjectInspectorFactory.getStandardMapObjectInspector(
          PrimitiveObjectInspectorFactory.javaStringObjectInspector,
          PrimitiveObjectInspectorFactory.javaStringObjectInspector), fields
          .get(5).getFieldObjectInspector());
    } catch (Throwable e) {
      e.printStackTrace();
      throw e;
    }

  }
  @Test
  public void testBucketIdGeneration() {
    ArrayList<String> fieldNames = new ArrayList<String>();
    fieldNames.add("firstInteger");
    fieldNames.add("secondString");
    fieldNames.add("thirdBoolean");
    ArrayList<ObjectInspector> fieldObjectInspectors = new ArrayList<ObjectInspector>();
    fieldObjectInspectors
      .add(PrimitiveObjectInspectorFactory.javaIntObjectInspector);
    fieldObjectInspectors
      .add(PrimitiveObjectInspectorFactory.javaStringObjectInspector);
    fieldObjectInspectors
      .add(PrimitiveObjectInspectorFactory.javaBooleanObjectInspector);

    StandardStructObjectInspector soi1 = ObjectInspectorFactory.getStandardStructObjectInspector(fieldNames, fieldObjectInspectors);
    ArrayList<Object> struct = new ArrayList<Object>(3);
    struct.add(1);
    struct.add("two");
    struct.add(true);

    int hashCode = ObjectInspectorUtils.getBucketHashCodeOld(struct.toArray(), fieldObjectInspectors.toArray(new ObjectInspector[fieldObjectInspectors.size()]));
    assertEquals("", 3574518, hashCode);
    int bucketId = ObjectInspectorUtils.getBucketNumberOld(struct.toArray(), fieldObjectInspectors.toArray(new ObjectInspector[fieldObjectInspectors.size()]), 16);
    assertEquals("", 6, bucketId);
    assertEquals("", bucketId, ObjectInspectorUtils.getBucketNumber(hashCode, 16));
  }

  @Test
  public void testBucketHashGeneration() {
    ArrayList<String> fieldNames = new ArrayList<String>();
    fieldNames.add("d");
    fieldNames.add("ts");
    ArrayList<ObjectInspector> fieldObjectInspectors = new ArrayList<ObjectInspector>();
    fieldObjectInspectors
        .add(PrimitiveObjectInspectorFactory.javaDateObjectInspector);
    fieldObjectInspectors
        .add(PrimitiveObjectInspectorFactory.javaTimestampObjectInspector);
    fieldObjectInspectors
        .add(PrimitiveObjectInspectorFactory.javaTimestampObjectInspector);

    StandardStructObjectInspector soi1 = ObjectInspectorFactory.getStandardStructObjectInspector(fieldNames, fieldObjectInspectors);
    ArrayList<Object> struct = new ArrayList<Object>(2);
    struct.add(Date.of(1970, 1, 1));
    struct.add(Timestamp.valueOf("1969-12-31 16:00:00"));
    struct.add(Timestamp.valueOf("1970-01-01 00:00:00"));

    Object[] bucketFields = struct.toArray();
    ObjectInspector[] bucketFieldInspectors = fieldObjectInspectors.toArray(new ObjectInspector[fieldObjectInspectors.size()]);
    int fieldHash = ObjectInspectorUtils.hashCode(bucketFields[0], bucketFieldInspectors[0]);
    assertEquals("", 0, fieldHash);
    fieldHash = ObjectInspectorUtils.hashCode(bucketFields[1], bucketFieldInspectors[1]);
    assertEquals("", 0, fieldHash);
    fieldHash = ObjectInspectorUtils.hashCode(bucketFields[2], bucketFieldInspectors[2]);
    assertEquals("", 7200, fieldHash);
  }

  /**
   * HIVE-30310: the murmur bucket/shuffle hash of a BINARY value must depend only on its logical
   * length, not on the capacity of the backing array. A reused BytesWritable keeps stale bytes
   * past getLength() after it has grown, so hashing the whole backing array made equal values hash
   * differently and land in different buckets/reducers.
   */
  @Test
  public void testBucketHashCodeBinaryIgnoresStaleBytes() {
    ObjectInspector[] ois =
        new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableBinaryObjectInspector };

    byte[] key = "k1".getBytes(StandardCharsets.UTF_8);

    // A reused writable: first hold a longer value so the backing array grows, then shrink to the
    // short key. set() does not zero the tail, so getBytes() past getLength() holds stale bytes.
    BytesWritable reused = new BytesWritable();
    reused.set(new BytesWritable("a-much-longer-previous-value".getBytes(StandardCharsets.UTF_8)));
    reused.set(new BytesWritable(key));
    assertEquals(key.length, reused.getLength());
    assertTrue("stale bytes should remain past the logical length",
        reused.getBytes().length > reused.getLength());

    // A freshly sized writable holding exactly the key (capacity == length, no stale bytes).
    BytesWritable exact = new BytesWritable(key);
    assertEquals(exact.getBytes().length, exact.getLength());

    int reusedHash = ObjectInspectorUtils.getBucketHashCode(new Object[] { reused }, ois);
    int exactHash = ObjectInspectorUtils.getBucketHashCode(new Object[] { exact }, ois);

    assertEquals("murmur hash of a BINARY value must depend only on its logical length",
        exactHash, reusedHash);
  }
}
