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
package org.apache.hadoop.hive.ql.exec.vector.expressions;

import java.util.Arrays;
import java.util.Random;

import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.serde2.io.ByteWritable;
import org.apache.hadoop.hive.serde2.io.ShortWritable;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorUtils;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.io.BooleanWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hive.benchmark.vectorization.ColumnVectorGenUtil;
import org.junit.Assert;
import org.junit.Test;

public class TestMurmurHashExpression {

  private Random rand = new Random(TestMurmurHashExpression.class.getName().getBytes().hashCode());
  private int SIZE = VectorizedRowBatch.DEFAULT_SIZE;

  @Test
  public void testMurmurHashStringColIntCol() throws HiveException {
    BytesColumnVector cvString = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), false, false, SIZE, rand);
    LongColumnVector cvInt = (LongColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("bigint"), false, false, SIZE, rand);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvString;
    vrb.cols[1] = cvInt;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateStringColIntCol(vrb, TypeInfoFactory.longTypeInfo);

    for (int i = 0; i < SIZE; i++) {
      Text t = new Text();
      t.set(cvString.vector[i], cvString.start[i], cvString.length[i]);
      Assert.assertEquals(
          ObjectInspectorUtils.getBucketHashCode(
              new Object[] { t, new LongWritable(cvInt.vector[i]) },
              new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableStringObjectInspector,
                  PrimitiveObjectInspectorFactory.writableLongObjectInspector }),
          ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }

  @Test
  public void testMurmurHashStringColStringCol() throws HiveException {
    BytesColumnVector cvString1 = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), false, false, SIZE, rand);
    BytesColumnVector cvString2 = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), false, false, SIZE, rand);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvString1;
    vrb.cols[1] = cvString2;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateStringColStringCol(vrb);

    Assert.assertEquals(false, vrb.cols[2].isRepeating); // non-repeating

    for (int i = 0; i < SIZE; i++) {
      Text t1 = new Text();
      t1.set(cvString1.vector[i], cvString1.start[i], cvString1.length[i]);
      Text t2 = new Text();
      t2.set(cvString2.vector[i], cvString2.start[i], cvString2.length[i]);

      Assert.assertEquals(
          ObjectInspectorUtils.getBucketHashCode(new Object[] { t1, t2 },
              new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableStringObjectInspector,
                  PrimitiveObjectInspectorFactory.writableStringObjectInspector }),
          ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }

  @Test
  public void testMurmurHashIntColIntCol() throws HiveException {
    LongColumnVector cvInt1 = (LongColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("bigint"), false, false, SIZE, rand);
    LongColumnVector cvInt2 = (LongColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("bigint"), false, false, SIZE, rand);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvInt1;
    vrb.cols[1] = cvInt2;

    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateIntColIntCol(vrb, TypeInfoFactory.longTypeInfo, TypeInfoFactory.longTypeInfo);

    Assert.assertEquals(false, vrb.cols[2].isRepeating); // non-repeating

    for (int i = 0; i < SIZE; i++) {
      Assert.assertEquals(ObjectInspectorUtils.getBucketHashCode(
          new Object[] { new LongWritable(cvInt1.vector[i]), new LongWritable(cvInt2.vector[i]) },
          new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableLongObjectInspector,
              PrimitiveObjectInspectorFactory.writableLongObjectInspector }),
          ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }

  @Test
  public void testMurmurHashRepeating() throws HiveException {
    BytesColumnVector cvString1 = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), false, true, SIZE, rand);
    BytesColumnVector cvString2 = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), false, true, SIZE, rand);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvString1;
    vrb.cols[1] = cvString2;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateStringColStringCol(vrb);

    Assert.assertEquals(true, vrb.cols[2].isRepeating); // both of the inputs were repeating

    Text t1 = new Text();
    t1.set(cvString1.vector[0], cvString1.start[0], cvString1.length[0]);
    Text t2 = new Text();
    t2.set(cvString2.vector[0], cvString2.start[0], cvString2.length[0]);

    // output's first element is the hash of first input elements
    Assert.assertEquals(
        ObjectInspectorUtils.getBucketHashCode(new Object[] { t1, t2 },
            new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableStringObjectInspector,
                PrimitiveObjectInspectorFactory.writableStringObjectInspector }),
        ((LongColumnVector) vrb.cols[2]).vector[0]);
  }

  @Test
  public void testMurmurHashRepeatingBothNulls() throws HiveException {
    BytesColumnVector cvString1 = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), false, true, SIZE, rand);
    BytesColumnVector cvString2 = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), false, true, SIZE, rand);

    cvString1.isNull[0] = true;
    cvString2.isNull[0] = true;

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvString1;
    vrb.cols[1] = cvString2;
    vrb.cols[2] = new LongColumnVector(SIZE);

    // fake output value to test short-circuiting
    ((LongColumnVector) vrb.cols[2]).vector[1] = 1234;

    evaluateStringColStringCol(vrb);

    Assert.assertEquals(true, vrb.cols[2].isRepeating); // both of the inputs were repeating

    // output's first element is 0, which is hash of null elements
    Assert.assertEquals(0, ((LongColumnVector) vrb.cols[2]).vector[0]);

    // if isRepeating, vectorization logic is not supposed to touch other elements than 0th
    Assert.assertEquals(1234, ((LongColumnVector) vrb.cols[2]).vector[1]);
  }

  @Test
  public void testMurmurHashWithNullsString() throws HiveException {
    BytesColumnVector cvString1 = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), true, false, SIZE, rand);
    BytesColumnVector cvString2 = (BytesColumnVector) ColumnVectorGenUtil.generateColumnVector(
        TypeInfoFactory.getPrimitiveTypeInfo("string"), true, false, SIZE, rand);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvString1;
    vrb.cols[1] = cvString2;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateStringColStringCol(vrb);

    Assert.assertEquals(false, vrb.cols[2].isRepeating); // non-repeating

    for (int i = 0; i < SIZE; i++) {
      Text t1 = null;
      if (!cvString1.isNull[i]) {
        t1 = new Text();
        t1.set(cvString1.vector[i], cvString1.start[i], cvString1.length[i]);
      }

      Text t2 = null;
      if (!cvString2.isNull[i]) {
        t2 = new Text();
        t2.set(cvString2.vector[i], cvString2.start[i], cvString2.length[i]);
      }

      Assert.assertEquals(
          ObjectInspectorUtils.getBucketHashCode(new Object[] { t1, t2 },
              new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableStringObjectInspector,
                  PrimitiveObjectInspectorFactory.writableStringObjectInspector }),
          ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }

  @Test
  public void testMurmurHashWithNullsInt() throws HiveException {
    LongColumnVector cvInt1 = (LongColumnVector) ColumnVectorGenUtil
        .generateColumnVector(TypeInfoFactory.getPrimitiveTypeInfo("bigint"), true, false, SIZE, rand);
    LongColumnVector cvInt2 = (LongColumnVector) ColumnVectorGenUtil
        .generateColumnVector(TypeInfoFactory.getPrimitiveTypeInfo("bigint"), true, false, SIZE, rand);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvInt1;
    vrb.cols[1] = cvInt2;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateIntColIntCol(vrb, TypeInfoFactory.longTypeInfo, TypeInfoFactory.longTypeInfo);

    Assert.assertEquals(false, vrb.cols[2].isRepeating); // non-repeating

    for (int i = 0; i < SIZE; i++) {
      Assert.assertEquals(
          ObjectInspectorUtils.getBucketHashCode(
              new Object[] { cvInt1.isNull[i] ? null : new LongWritable(cvInt1.vector[i]),
                  cvInt2.isNull[i] ? null : new LongWritable(cvInt2.vector[i]) },
              new ObjectInspector[] { PrimitiveObjectInspectorFactory.writableLongObjectInspector,
                  PrimitiveObjectInspectorFactory.writableLongObjectInspector }),
          ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }


  private BytesColumnVector createBytesColumnVector(Text value, boolean isRepeating) {
    BytesColumnVector bcv = new BytesColumnVector(SIZE);
    bcv.initBuffer(value.getLength());
    bcv.noNulls = true;
    bcv.isRepeating = isRepeating;

    byte[] bytes = value.copyBytes();
    if (isRepeating) {
      bcv.setRef(0, bytes, 0, value.getLength());
      for (int i = 1; i < SIZE; i++) {
        // modify length[i] to mimic ColumnVector reusing.
        bcv.length[i] = 10;
      }
    } else {
      for (int i = 0; i < SIZE; i++) {
        bcv.setRef(i, bytes, 0, value.getLength());
      }
    }

    return bcv;
  }

  private LongColumnVector createLongColumnVector(long value, boolean isRepeating) {
    LongColumnVector lcv = new LongColumnVector(SIZE);
    lcv.noNulls = true;
    lcv.isRepeating = isRepeating;
    if (isRepeating) {
      lcv.vector[0] = value;
    } else {
      for (int i = 0; i < SIZE; i++) {
        lcv.vector[i] = value;
      }
    }

    return lcv;
  }

  @Test
  public void testMurmurHashStringColStringColSingleRepeating() throws HiveException {
    Text text = new Text("Value");
    BytesColumnVector cvString1 = createBytesColumnVector(text, false);
    BytesColumnVector cvString2 = createBytesColumnVector(text, true);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvString1;
    vrb.cols[1] = cvString2;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateStringColStringCol(vrb);

    Assert.assertFalse(vrb.cols[2].isRepeating);

    for (int i = 0; i < SIZE; i++) {
      Assert.assertEquals(-452676736, ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }

  @Test
  public void testMurmurHashIntColIntColSingleRepeating() throws HiveException {
    long num = 7640254796529531955L;
    LongColumnVector cvLong1 = createLongColumnVector(num, false);
    LongColumnVector cvLong2 = createLongColumnVector(num, true);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvLong1;
    vrb.cols[1] = cvLong2;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateIntColIntCol(vrb, TypeInfoFactory.longTypeInfo, TypeInfoFactory.longTypeInfo);

    Assert.assertFalse(vrb.cols[2].isRepeating);

    for (int i = 0; i < SIZE; i++) {
      Assert.assertEquals(1533409056, ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }

  @Test
  public void testMurmurHashNonRepeatingStringColRepeatingIntCol() throws HiveException {
    Text text = new Text("Value");
    long num = 7640254796529531955L;

    BytesColumnVector cvString = createBytesColumnVector(text, false);
    LongColumnVector cvLong = createLongColumnVector(num, true);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvString;
    vrb.cols[1] = cvLong;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateStringColIntCol(vrb, TypeInfoFactory.longTypeInfo);

    Assert.assertFalse(vrb.cols[2].isRepeating);

    for (int i = 0; i < SIZE; i++) {
      Assert.assertEquals(1622654365, ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }

  @Test
  public void testMurmurHashRepeatingStringColNonRepeatingIntCol() throws HiveException {
    Text text = new Text("Value");
    long num = 7640254796529531955L;

    BytesColumnVector cvString = createBytesColumnVector(text, true);
    LongColumnVector cvLong = createLongColumnVector(num, false);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = cvString;
    vrb.cols[1] = cvLong;
    vrb.cols[2] = new LongColumnVector(SIZE);

    evaluateStringColIntCol(vrb, TypeInfoFactory.longTypeInfo);

    Assert.assertFalse(vrb.cols[2].isRepeating);

    for (int i = 0; i < SIZE; i++) {
      Assert.assertEquals(1622654365, ((LongColumnVector) vrb.cols[2]).vector[i]);
    }
  }

  private static final TypeInfo[] INT_FAMILY_TYPES = {TypeInfoFactory.booleanTypeInfo,
      TypeInfoFactory.byteTypeInfo, TypeInfoFactory.shortTypeInfo, TypeInfoFactory.intTypeInfo,
      TypeInfoFactory.longTypeInfo};

  @Test
  public void testMurmurHashIntColIntColAllTypesMatchRowMode() throws HiveException {
    for (TypeInfo type1 : INT_FAMILY_TYPES) {
      for (TypeInfo type2 : INT_FAMILY_TYPES) {
        assertMatchesRowMode(new MurmurHashIntColIntCol(0, 1, 2), intFamilyColumn(type1, false),
            intFamilyColumn(type2, false));
      }
    }
  }

  @Test
  public void testMurmurHashIntColIntColAllTypesWithNullsMatchRowMode() throws HiveException {
    for (TypeInfo type1 : INT_FAMILY_TYPES) {
      for (TypeInfo type2 : INT_FAMILY_TYPES) {
        assertMatchesRowMode(new MurmurHashIntColIntCol(0, 1, 2), intFamilyColumn(type1, true),
            intFamilyColumn(type2, true));
      }
    }
  }

  @Test
  public void testMurmurHashIntColIntColAllTypesRepeatingMatchRowMode() throws HiveException {
    for (TypeInfo type1 : INT_FAMILY_TYPES) {
      for (TypeInfo type2 : INT_FAMILY_TYPES) {
        long[] edges1 = edgeValues(type1);
        long[] edges2 = edgeValues(type2);
        for (int k = 0; k < edges1.length; k++) {
          Column repeating1 = repeatingIntFamilyColumn(type1, edges1[k]);
          Column repeating2 = repeatingIntFamilyColumn(type2, edges2[k % edges2.length]);
          assertMatchesRowMode(new MurmurHashIntColIntCol(0, 1, 2), repeating1, repeating2);
          assertMatchesRowMode(new MurmurHashIntColIntCol(0, 1, 2), repeating1, intFamilyColumn(type2, false));
          assertMatchesRowMode(new MurmurHashIntColIntCol(0, 1, 2), intFamilyColumn(type1, false), repeating2);
        }
      }
    }
  }

  @Test
  public void testMurmurHashStringColIntColAllTypesMatchRowMode() throws HiveException {
    for (TypeInfo type : INT_FAMILY_TYPES) {
      assertMatchesRowMode(new MurmurHashStringColIntCol(0, 1, 2), stringColumn(false, false),
          intFamilyColumn(type, false));
    }
  }

  @Test
  public void testMurmurHashStringColIntColAllTypesWithNullsMatchRowMode() throws HiveException {
    for (TypeInfo type : INT_FAMILY_TYPES) {
      assertMatchesRowMode(new MurmurHashStringColIntCol(0, 1, 2), stringColumn(true, false),
          intFamilyColumn(type, true));
    }
  }

  @Test
  public void testMurmurHashStringColIntColAllTypesRepeatingMatchRowMode() throws HiveException {
    for (TypeInfo type : INT_FAMILY_TYPES) {
      for (long value : edgeValues(type)) {
        Column repeatingInt = repeatingIntFamilyColumn(type, value);
        assertMatchesRowMode(new MurmurHashStringColIntCol(0, 1, 2), stringColumn(false, true), repeatingInt);
        assertMatchesRowMode(new MurmurHashStringColIntCol(0, 1, 2), stringColumn(false, true),
            intFamilyColumn(type, false));
        assertMatchesRowMode(new MurmurHashStringColIntCol(0, 1, 2), stringColumn(false, false), repeatingInt);
      }
    }
  }

  /**
   * hash(hash(bigint, bigint), bigint): the inner expression's output is an int that feeds the
   * outer expression, as it happens for murmur_hash with three or more arguments.
   */
  @Test
  public void testMurmurHashNestedIntColIntColMatchesRowMode() throws HiveException {
    for (boolean nulls : new boolean[] {false, true}) {
      Column a = intFamilyColumn(TypeInfoFactory.longTypeInfo, nulls);
      Column b = intFamilyColumn(TypeInfoFactory.longTypeInfo, nulls);
      Column c = intFamilyColumn(TypeInfoFactory.longTypeInfo, nulls);

      VectorizedRowBatch vrb = new VectorizedRowBatch(5, SIZE);
      vrb.cols[0] = a.vector;
      vrb.cols[1] = b.vector;
      vrb.cols[2] = new LongColumnVector(SIZE);
      vrb.cols[3] = c.vector;
      vrb.cols[4] = new LongColumnVector(SIZE);

      MurmurHashIntColIntCol inner = new MurmurHashIntColIntCol(0, 1, 2);
      inner.setInputTypeInfos(a.typeInfo, b.typeInfo);
      MurmurHashIntColIntCol outer = new MurmurHashIntColIntCol(2, 3, 4);
      outer.setInputTypeInfos(TypeInfoFactory.intTypeInfo, c.typeInfo);
      outer.setChildExpressions(new VectorExpression[] {inner});
      outer.evaluate(vrb);

      for (int i = 0; i < SIZE; i++) {
        int innerHash = ObjectInspectorUtils.getBucketHashCode(new Object[] {a.rowValues[i], b.rowValues[i]},
            new ObjectInspector[] {a.inspector, b.inspector});
        int expected = ObjectInspectorUtils.getBucketHashCode(
            new Object[] {new IntWritable(innerHash), c.rowValues[i]},
            new ObjectInspector[] {PrimitiveObjectInspectorFactory.writableIntObjectInspector, c.inspector});
        Assert.assertEquals("row " + i + " (nulls: " + nulls + ")", expected,
            ((LongColumnVector) vrb.cols[4]).vector[i]);
      }
    }
  }

  private void evaluateStringColStringCol(VectorizedRowBatch vrb) throws HiveException {
    MurmurHashStringColStringCol expr = new MurmurHashStringColStringCol(0, 1, 2);
    expr.setInputTypeInfos(TypeInfoFactory.stringTypeInfo, TypeInfoFactory.stringTypeInfo);
    expr.evaluate(vrb);
  }

  private void evaluateStringColIntCol(VectorizedRowBatch vrb, TypeInfo intType) throws HiveException {
    MurmurHashStringColIntCol expr = new MurmurHashStringColIntCol(0, 1, 2);
    expr.setInputTypeInfos(TypeInfoFactory.stringTypeInfo, intType);
    expr.evaluate(vrb);
  }

  private void evaluateIntColIntCol(VectorizedRowBatch vrb, TypeInfo type1, TypeInfo type2)
      throws HiveException {
    MurmurHashIntColIntCol expr = new MurmurHashIntColIntCol(0, 1, 2);
    expr.setInputTypeInfos(type1, type2);
    expr.evaluate(vrb);
  }

  /** A column vector together with what row mode sees for each of its rows (null for NULL). */
  private static final class Column {
    final TypeInfo typeInfo;
    final ColumnVector vector;
    final ObjectInspector inspector;
    final Object[] rowValues;

    Column(TypeInfo typeInfo, ColumnVector vector, Object[] rowValues) {
      this.typeInfo = typeInfo;
      this.vector = vector;
      this.inspector = PrimitiveObjectInspectorFactory
          .getPrimitiveWritableObjectInspector((PrimitiveTypeInfo) typeInfo);
      this.rowValues = rowValues;
    }
  }

  /** Evaluates the expression on the two columns and compares each row with the row mode hash. */
  private void assertMatchesRowMode(MurmurHashExpression expr, Column col1, Column col2)
      throws HiveException {
    expr.setInputTypeInfos(col1.typeInfo, col2.typeInfo);

    VectorizedRowBatch vrb = new VectorizedRowBatch(3, SIZE);
    vrb.cols[0] = col1.vector;
    vrb.cols[1] = col2.vector;
    LongColumnVector output = new LongColumnVector(SIZE);
    vrb.cols[2] = output;
    expr.evaluate(vrb);

    boolean bothRepeating = col1.vector.isRepeating && col2.vector.isRepeating;
    Assert.assertEquals(bothRepeating, output.isRepeating);
    for (int i = 0; i < (bothRepeating ? 1 : SIZE); i++) {
      int expected = ObjectInspectorUtils.getBucketHashCode(new Object[] {col1.rowValues[i], col2.rowValues[i]},
          new ObjectInspector[] {col1.inspector, col2.inspector});
      Assert.assertEquals(expr.getClass().getSimpleName() + "(" + col1.typeInfo + ", " + col2.typeInfo
          + "), row " + i + ", values " + col1.rowValues[i] + ", " + col2.rowValues[i], expected,
          output.vector[i]);
    }
  }

  /** Edge values first, then random values of the type's range; optionally with some nulls. */
  private Column intFamilyColumn(TypeInfo type, boolean withNulls) {
    long[] edges = edgeValues(type);
    LongColumnVector lcv = new LongColumnVector(SIZE);
    lcv.noNulls = !withNulls;
    Object[] rowValues = new Object[SIZE];
    for (int i = 0; i < SIZE; i++) {
      long value = i < edges.length ? edges[i] : randomValue(type);
      if (withNulls && rand.nextInt(4) == 0) {
        lcv.isNull[i] = true;
        lcv.vector[i] = value; // row mode never sees it
      } else {
        lcv.vector[i] = value;
        rowValues[i] = toWritable(type, value);
      }
    }
    return new Column(type, lcv, rowValues);
  }

  private Column repeatingIntFamilyColumn(TypeInfo type, long value) {
    LongColumnVector lcv = createLongColumnVector(value, true);
    Object[] rowValues = new Object[SIZE];
    Arrays.fill(rowValues, toWritable(type, value));
    return new Column(type, lcv, rowValues);
  }

  private Column stringColumn(boolean withNulls, boolean repeating) {
    BytesColumnVector bcv = new BytesColumnVector(SIZE);
    bcv.initBuffer(16);
    bcv.noNulls = !withNulls;
    bcv.isRepeating = repeating;
    Object[] rowValues = new Object[SIZE];
    for (int i = 0; i < (repeating ? 1 : SIZE); i++) {
      if (withNulls && rand.nextInt(4) == 0) {
        bcv.isNull[i] = true;
      } else {
        Text text = new Text("value_" + rand.nextInt());
        bcv.setVal(i, text.getBytes(), 0, text.getLength());
        rowValues[i] = text;
      }
    }
    if (repeating) {
      Arrays.fill(rowValues, rowValues[0]);
    }
    return new Column(TypeInfoFactory.stringTypeInfo, bcv, rowValues);
  }

  private static long[] edgeValues(TypeInfo type) {
    switch (((PrimitiveTypeInfo) type).getPrimitiveCategory()) {
      case BOOLEAN:
        return new long[] {0, 1};
      case BYTE:
        return new long[] {Byte.MIN_VALUE, Byte.MAX_VALUE, -1, 0, 1};
      case SHORT:
        return new long[] {Short.MIN_VALUE, Short.MAX_VALUE, -1, 0, 1};
      case INT:
        return new long[] {Integer.MIN_VALUE, Integer.MAX_VALUE, -1, 0, 1};
      default:
        return new long[] {Long.MIN_VALUE, Long.MAX_VALUE, -1, 0, 1};
    }
  }

  private long randomValue(TypeInfo type) {
    switch (((PrimitiveTypeInfo) type).getPrimitiveCategory()) {
      case BOOLEAN:
        return rand.nextInt(2);
      case BYTE:
        return (byte) rand.nextInt();
      case SHORT:
        return (short) rand.nextInt();
      case INT:
        return rand.nextInt();
      default:
        return rand.nextLong();
    }
  }

  private static Object toWritable(TypeInfo type, long value) {
    switch (((PrimitiveTypeInfo) type).getPrimitiveCategory()) {
      case BOOLEAN:
        return new BooleanWritable(value != 0);
      case BYTE:
        return new ByteWritable((byte) value);
      case SHORT:
        return new ShortWritable((short) value);
      case INT:
        return new IntWritable((int) value);
      default:
        return new LongWritable(value);
    }
  }
}
