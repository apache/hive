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
package org.apache.hadoop.hive.ql.io.parquet.vector;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.DateTimeException;
import java.time.ZoneOffset;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.io.parquet.timestamp.NanoTime;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetRowGroupDecoder.TimestampConversionOptions;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.Test;

public class TestDictionaryValues {

  private static final int JULIAN_DAY_2020_06_01 = 2_459_002;
  /** February 29, 1500: a day of the Julian calendar that the proleptic Gregorian one doesn't have. */
  private static final int JULIAN_DAY_1500_02_29 = 2_268_992;

  /** An entry whose conversion fails, here an INT96 date read as a string, fails only the rows that read it. */
  @Test
  public void testFailingEntryFailsOnlyItsRows() throws IOException {
    Dictionary dictionary = mock(Dictionary.class);
    when(dictionary.getMaxId()).thenReturn(2);
    when(dictionary.decodeToBinary(0)).thenReturn(new NanoTime(JULIAN_DAY_2020_06_01, 0).toBinary());
    when(dictionary.decodeToBinary(1)).thenReturn(new NanoTime(JULIAN_DAY_1500_02_29, 0).toBinary());
    when(dictionary.decodeToBinary(2)).thenReturn(new NanoTime(JULIAN_DAY_2020_06_01 + 1, 0).toBinary());
    BytesColumnVector column = new BytesColumnVector(2);
    DictionaryValues values = DictionaryValues.create(dictionary,
        Types.required(PrimitiveTypeName.INT96).named("ts"), TypeInfoFactory.stringTypeInfo,
        new TimestampConversionOptions(false, ZoneOffset.UTC, false, false), column, null);

    values.decodeDictionaryIds(2, 2, 0, column, new int[] {0, 2});
    assertEquals("2020-06-01 00:00:00", column.toString(0));
    assertEquals("2020-06-02 00:00:00", column.toString(1));

    int[] failing = {0, 1};
    DateTimeException e =
        assertThrows(DateTimeException.class, () -> values.decodeDictionaryIds(2, 2, 0, column, failing));
    assertEquals("Invalid date 'February 29' as '1500' is not a leap year", e.getMessage());

    values.decodeDictionaryIds(2, 2, 0, column, new int[] {2, 0});
    assertEquals("2020-06-02 00:00:00", column.toString(0));
  }
}
