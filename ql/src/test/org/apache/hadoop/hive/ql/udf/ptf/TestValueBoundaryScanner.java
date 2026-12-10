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
package org.apache.hadoop.hive.ql.udf.ptf;

import java.time.ZoneId;

import org.apache.hadoop.hive.common.type.Date;
import org.apache.hadoop.hive.common.type.HiveChar;
import org.apache.hadoop.hive.common.type.HiveVarchar;
import org.apache.hadoop.hive.common.type.Timestamp;
import org.apache.hadoop.hive.common.type.TimestampTZ;
import org.apache.hadoop.hive.ql.plan.ptf.OrderExpressionDef;
import org.apache.hadoop.hive.ql.plan.ptf.PTFExpressionDef;
import org.apache.hadoop.hive.serde2.io.DateWritableV2;
import org.apache.hadoop.hive.serde2.io.DoubleWritable;
import org.apache.hadoop.hive.serde2.io.HiveCharWritable;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.hadoop.hive.serde2.io.HiveVarcharWritable;
import org.apache.hadoop.hive.serde2.io.TimestampLocalTZWritable;
import org.apache.hadoop.hive.serde2.io.TimestampWritableV2;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.io.BooleanWritable;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.junit.Assert;
import org.junit.Test;

public class TestValueBoundaryScanner {

  @Test
  public void testLongEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableLongObjectInspector);

    LongValueBoundaryScanner scanner =
        new LongValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    LongWritable w1 = new LongWritable(1);
    LongWritable w2 = new LongWritable(2);

    Assert.assertTrue(scanner.isEqual(w1, w1));

    Assert.assertFalse(scanner.isEqual(w1, w2));
    Assert.assertFalse(scanner.isEqual(w2, w1));

    Assert.assertFalse(scanner.isEqual(null, w2));
    Assert.assertFalse(scanner.isEqual(w1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testDoubleEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableDoubleObjectInspector);

    DoubleValueBoundaryScanner scanner =
        new DoubleValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    DoubleWritable same1 = new DoubleWritable(1.25);
    DoubleWritable same2 = new DoubleWritable(1.25);
    DoubleWritable other = new DoubleWritable(2.5);
    // A non-canonical NaN payload. doubleToLongBits collapses every NaN to one value.
    DoubleWritable nan1 = new DoubleWritable(Double.NaN);
    DoubleWritable nan2 = new DoubleWritable(Double.longBitsToDouble(0x7ff8000000000001L));
    DoubleWritable negativeZero = new DoubleWritable(-0.0d);
    DoubleWritable positiveZero = new DoubleWritable(0.0d);

    Assert.assertTrue(scanner.isEqual(same1, same2));
    Assert.assertTrue(scanner.isEqual(nan1, nan1));
    Assert.assertTrue(scanner.isEqual(nan1, nan2));
    Assert.assertTrue(scanner.isEqual(negativeZero, positiveZero));
    Assert.assertTrue(scanner.isEqual(positiveZero, negativeZero));

    Assert.assertFalse(scanner.isEqual(same1, other));
    Assert.assertFalse(scanner.isEqual(nan1, same1));
    Assert.assertFalse(scanner.isEqual(nan1, positiveZero));

    Assert.assertFalse(scanner.isEqual(null, same1));
    Assert.assertFalse(scanner.isEqual(same1, null));
    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testFloatEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableFloatObjectInspector);

    // Row mode promotes float order keys through the double scanner.
    DoubleValueBoundaryScanner scanner =
        new DoubleValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    FloatWritable same1 = new FloatWritable(1.25f);
    FloatWritable same2 = new FloatWritable(1.25f);
    FloatWritable other = new FloatWritable(2.5f);
    FloatWritable nan1 = new FloatWritable(Float.NaN);
    FloatWritable nan2 = new FloatWritable(Float.intBitsToFloat(0x7fc00001));
    FloatWritable negativeZero = new FloatWritable(-0.0f);
    FloatWritable positiveZero = new FloatWritable(0.0f);

    Assert.assertTrue(scanner.isEqual(same1, same2));
    Assert.assertTrue(scanner.isEqual(nan1, nan2));
    Assert.assertTrue(scanner.isEqual(negativeZero, positiveZero));

    Assert.assertFalse(scanner.isEqual(same1, other));
    Assert.assertFalse(scanner.isEqual(nan1, positiveZero));

    Assert.assertFalse(scanner.isEqual(null, same1));
    Assert.assertFalse(scanner.isEqual(same1, null));
    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testDoublePrimitiveEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.javaDoubleObjectInspector);

    DoublePrimitiveValueBoundaryScanner scanner =
        new DoublePrimitiveValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    Double same1 = Double.valueOf(1.25);
    Double same2 = Double.valueOf(1.25);
    Double nan1 = Double.valueOf(Double.NaN);
    Double nan2 = Double.valueOf(Double.longBitsToDouble(0x7ff8000000000001L));

    Assert.assertNotSame(same1, same2);
    Assert.assertTrue(scanner.isEqual(same1, same2));
    Assert.assertTrue(scanner.isEqual(nan1, nan1));
    Assert.assertTrue(scanner.isEqual(nan1, nan2));
    Assert.assertTrue(scanner.isEqual(-0.0d, 0.0d));
    Assert.assertTrue(scanner.isEqual(0.0d, -0.0d));

    Assert.assertFalse(scanner.isEqual(same1, Double.valueOf(2.5)));
    Assert.assertFalse(scanner.isEqual(nan1, 0.0d));
    Assert.assertFalse(scanner.isEqual(nan1, 1.25d));

    Assert.assertFalse(scanner.isEqual(null, same1));
    Assert.assertFalse(scanner.isEqual(same1, null));
    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testHiveDecimalEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableHiveDecimalObjectInspector);

    HiveDecimalValueBoundaryScanner scanner =
        new HiveDecimalValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    HiveDecimalWritable w1 = new HiveDecimalWritable(1);
    HiveDecimalWritable w2 = new HiveDecimalWritable(2);

    Assert.assertTrue(scanner.isEqual(w1, w1));

    Assert.assertFalse(scanner.isEqual(w1, w2));
    Assert.assertFalse(scanner.isEqual(w2, w1));

    Assert.assertFalse(scanner.isEqual(null, w2));
    Assert.assertFalse(scanner.isEqual(w1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testDateEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableDateObjectInspector);

    DateValueBoundaryScanner scanner =
        new DateValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    Date date = new Date();
    date.setTimeInMillis(86400000); //epoch+1 day
    DateWritableV2 w1 = new DateWritableV2(date);
    DateWritableV2 w2 = new DateWritableV2(date);
    DateWritableV2 w3 = new DateWritableV2(); // empty

    Assert.assertTrue(scanner.isEqual(w1, w2));
    Assert.assertTrue(scanner.isEqual(w2, w1));

    // empty == epoch
    Assert.assertTrue(scanner.isEqual(w3, new DateWritableV2(new Date())));
    // empty != another non-epoch
    Assert.assertFalse(scanner.isEqual(w3, w1));

    Assert.assertFalse(scanner.isEqual(null, w2));
    Assert.assertFalse(scanner.isEqual(w1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testTimestampEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableTimestampObjectInspector);

    TimestampValueBoundaryScanner scanner =
        new TimestampValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    Timestamp ts = new Timestamp();
    ts.setTimeInMillis(1000);

    TimestampWritableV2 w1 = new TimestampWritableV2(ts);
    TimestampWritableV2 w2 = new TimestampWritableV2(ts);
    TimestampWritableV2 w3 = new TimestampWritableV2(); // empty

    Assert.assertTrue(scanner.isEqual(w1, w2));
    Assert.assertTrue(scanner.isEqual(w2, w1));

    // empty == epoch
    Assert.assertTrue(scanner.isEqual(w3, new TimestampWritableV2(new Timestamp())));
    // empty != another non-epoch
    Assert.assertFalse(scanner.isEqual(w3, w1));

    Assert.assertFalse(scanner.isEqual(null, w2));
    Assert.assertFalse(scanner.isEqual(w1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testTimestampLocalTZEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableTimestampTZObjectInspector);

    TimestampLocalTZValueBoundaryScanner scanner =
        new TimestampLocalTZValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    TimestampTZ ts = new TimestampTZ();
    ts.set(10, 0, ZoneId.systemDefault());

    TimestampLocalTZWritable w1 = new TimestampLocalTZWritable(ts);
    TimestampLocalTZWritable w2 = new TimestampLocalTZWritable(ts);
    TimestampLocalTZWritable w3 = new TimestampLocalTZWritable(); // empty
    w3.setTimeZone(ZoneId.of("UTC"));

    Assert.assertTrue(scanner.isEqual(w1, w2));
    Assert.assertTrue(scanner.isEqual(w2, w1));

    // empty == epoch
    TimestampTZ epoch = new TimestampTZ();
    epoch.set(0, 0, ZoneId.of("UTC"));
    Assert.assertTrue(scanner.isEqual(w3, new TimestampLocalTZWritable(epoch)));
    // empty != another non-epoch
    Assert.assertFalse(scanner.isEqual(w1, w3));

    Assert.assertFalse(scanner.isEqual(null, w2));
    Assert.assertFalse(scanner.isEqual(w1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testStringEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableStringObjectInspector);

    StringValueBoundaryScanner scanner =
        new StringValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    Text w1 = new Text("a");
    Text w2 = new Text("b");

    Assert.assertTrue(scanner.isEqual(w1, w1));

    Assert.assertFalse(scanner.isEqual(w1, w2));
    Assert.assertFalse(scanner.isEqual(w2, w1));

    Assert.assertFalse(scanner.isEqual(null, w2));
    Assert.assertFalse(scanner.isEqual(w1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testVarcharEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableHiveVarcharObjectInspector);

    VarcharValueBoundaryScanner scanner =
        new VarcharValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    HiveVarcharWritable w1 = new HiveVarcharWritable(new HiveVarchar("abc", 3));
    HiveVarcharWritable w2 = new HiveVarcharWritable(new HiveVarchar("bcd", 3));

    Assert.assertTrue(scanner.isEqual(w1, w1));

    Assert.assertFalse(scanner.isEqual(w1, w2));
    Assert.assertFalse(scanner.isEqual(w2, w1));

    Assert.assertFalse(scanner.isEqual(null, w2));
    Assert.assertFalse(scanner.isEqual(w1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testCharEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableHiveCharObjectInspector);

    CharValueBoundaryScanner scanner = new CharValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    HiveCharWritable w1 = new HiveCharWritable(new HiveChar("a", 1));
    HiveCharWritable w2 = new HiveCharWritable(new HiveChar("b", 1));

    Assert.assertTrue(scanner.isEqual(w1, w1));

    Assert.assertFalse(scanner.isEqual(w1, w2));
    Assert.assertFalse(scanner.isEqual(w2, w1));

    Assert.assertFalse(scanner.isEqual(null, w2));
    Assert.assertFalse(scanner.isEqual(w1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testBooleanEquals() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableBooleanObjectInspector);

    BooleanValueBoundaryScanner scanner =
        new BooleanValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    BooleanWritable b1 = new BooleanWritable(true);
    BooleanWritable b2 =  new BooleanWritable(false);

    Assert.assertTrue(scanner.isEqual(b1, b1));

    Assert.assertFalse(scanner.isEqual(b1, b2));
    Assert.assertFalse(scanner.isEqual(b2, b1));

    Assert.assertFalse(scanner.isEqual(null, b2));
    Assert.assertFalse(scanner.isEqual(b1, null));

    Assert.assertTrue(scanner.isEqual(null, null));
  }

  @Test
  public void testTimestampIsDistanceGreater() {
    PTFExpressionDef argDef = new PTFExpressionDef();
    argDef.setOI(PrimitiveObjectInspectorFactory.writableTimestampObjectInspector);

    TimestampValueBoundaryScanner scanner =
        new TimestampValueBoundaryScanner(null, null, new OrderExpressionDef(argDef), false);
    Timestamp ts = new Timestamp();
    ts.setTimeInMillis(1000000); // 1000s

    TimestampWritableV2 w1 = new TimestampWritableV2(ts); // 1000s
    TimestampWritableV2 w2 = new TimestampWritableV2(ts); // 1000s
    TimestampWritableV2 w3 = new TimestampWritableV2(); // empty == epoch == 0s

    // equal timestamps, distance is not greater than 0
    Assert.assertFalse(scanner.isDistanceGreater(w1, w2, 0));
    Assert.assertFalse(scanner.isDistanceGreater(w2, w1, 0));

    // null comparison, true only if one value is null
    Assert.assertTrue(scanner.isDistanceGreater(w1, null, 100));
    Assert.assertTrue(scanner.isDistanceGreater(w2, null, 100));
    Assert.assertFalse(scanner.isDistanceGreater(null, null, 100));

    // 1000s distance
    Assert.assertTrue(scanner.isDistanceGreater(w1, w3, 999)); // 1000 > 999
    Assert.assertFalse(scanner.isDistanceGreater(w1, w3, 1000));
    Assert.assertFalse(scanner.isDistanceGreater(w1, w3, 1001));
  }
}
