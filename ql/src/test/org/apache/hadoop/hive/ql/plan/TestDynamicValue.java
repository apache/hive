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
package org.apache.hadoop.hive.ql.plan;

import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.TimeZone;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.type.Date;
import org.apache.hadoop.hive.common.type.HiveChar;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.common.type.HiveVarchar;
import org.apache.hadoop.hive.common.type.Timestamp;
import org.apache.hadoop.hive.common.type.TimestampTZ;
import org.apache.hadoop.hive.ql.io.sarg.ConvertAstToSearchArg;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDFBetween;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TimestampLocalTZTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class TestDynamicValue {

  @Test
  public void testLiteralEqualsConstant() {
    assertLiteralEqualsConstant(TypeInfoFactory.intTypeInfo, 1);
    assertLiteralEqualsConstant(TypeInfoFactory.floatTypeInfo, 1.5f);
    assertLiteralEqualsConstant(TypeInfoFactory.stringTypeInfo, "a");
    assertLiteralEqualsConstant(TypeInfoFactory.getVarcharTypeInfo(5), new HiveVarchar("a", 5));
    assertLiteralEqualsConstant(TypeInfoFactory.getCharTypeInfo(5), new HiveChar("a", 5));
    assertLiteralEqualsConstant(TypeInfoFactory.dateTypeInfo, Date.valueOf("2024-06-01"));
    assertLiteralEqualsConstant(TypeInfoFactory.timestampTypeInfo, Timestamp.valueOf("2024-06-01 05:16:17.123456"));
    assertLiteralEqualsConstant(TypeInfoFactory.getDecimalTypeInfo(10, 2), HiveDecimal.create("20.12"));
  }

  @Test
  public void testLocalTimeZoneLiteralKeepsInstant() {
    Instant instant = Instant.parse("2024-06-01T05:16:17.123456Z");
    ZoneId sessionZone = ZoneId.of("America/Los_Angeles");
    TimestampLocalTZTypeInfo type = new TimestampLocalTZTypeInfo(sessionZone.getId());
    TimestampTZ value = new TimestampTZ(instant.atZone(sessionZone));

    TimeZone defaultZone = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      assertEquals(java.sql.Timestamp.from(instant), resolved(type, value).getLiteral());
      assertLiteralEqualsConstant(type, value);
    } finally {
      TimeZone.setDefault(defaultZone);
    }
  }

  private static void assertLiteralEqualsConstant(PrimitiveTypeInfo type, Object value) {
    assertEquals(searchArgumentLiterals(type, new ExprNodeConstantDesc(type, value)),
        searchArgumentLiterals(type, new ExprNodeDynamicValueDesc(resolved(type, value))));
  }

  private static List<Object> searchArgumentLiterals(PrimitiveTypeInfo type, ExprNodeDesc bound) {
    ExprNodeGenericFuncDesc between = new ExprNodeGenericFuncDesc(TypeInfoFactory.booleanTypeInfo,
        new GenericUDFBetween(), List.of(new ExprNodeConstantDesc(false),
            new ExprNodeColumnDesc(type, "c", "t", false), bound, bound));
    return ConvertAstToSearchArg.create(new Configuration(false), between).getLeaves().getFirst().getLiteralList();
  }

  private static DynamicValue resolved(PrimitiveTypeInfo type, Object value) {
    Object writable = PrimitiveObjectInspectorFactory.getPrimitiveJavaObjectInspector(type)
        .getPrimitiveWritableObject(value);
    return new DynamicValue("id", type) {
      @Override
      public Object getValue() {
        return writable;
      }
    };
  }
}
