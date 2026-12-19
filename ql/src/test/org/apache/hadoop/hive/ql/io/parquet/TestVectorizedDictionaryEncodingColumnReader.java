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

package org.apache.hadoop.hive.ql.io.parquet;

import org.apache.parquet.column.ParquetProperties.WriterVersion;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;

public class TestVectorizedDictionaryEncodingColumnReader extends VectorizedColumnReaderTestBase {
  static boolean isDictionaryEncoding = true;

  @BeforeClass
  public static void setup() throws IOException {
    removeFile();
    writeData(initWriterFromFile(), isDictionaryEncoding);
    writeFlatFile(WriterVersion.PARQUET_1_0, isDictionaryEncoding);
    writeFlatFile(WriterVersion.PARQUET_2_0, isDictionaryEncoding);
  }

  @AfterClass
  public static void cleanup() throws IOException {
    removeFile();
    deleteFlatFiles(isDictionaryEncoding);
  }

  @Test
  public void testIntRead() throws Exception {
    intRead(isDictionaryEncoding);
    longReadInt(isDictionaryEncoding);
    floatReadInt(isDictionaryEncoding);
    doubleReadInt(isDictionaryEncoding);
  }

  @Test
  public void testLongRead() throws Exception {
    longRead(isDictionaryEncoding);
    floatReadLong(isDictionaryEncoding);
    doubleReadLong(isDictionaryEncoding);
  }

  @Test
  public void testTimestamp() throws Exception {
    timestampRead(isDictionaryEncoding);
    stringReadTimestamp(isDictionaryEncoding);
  }

  @Test
  public void testDoubleRead() throws Exception {
    doubleRead(isDictionaryEncoding);
    stringReadDouble(isDictionaryEncoding);
  }

  @Test
  public void testFloatRead() throws Exception {
    floatRead(isDictionaryEncoding);
    doubleReadFloat(isDictionaryEncoding);
  }

  @Test
  public void testBinaryRead() throws Exception {
    binaryRead(isDictionaryEncoding);
  }

  @Test
  public void testStructRead() throws Exception {
    structRead(isDictionaryEncoding);
  }

  @Test
  public void testNestedStructRead() throws Exception {
    structRead(isDictionaryEncoding);
  }

  @Test
  public void structReadSomeNull() throws Exception {
    structReadSomeNull(isDictionaryEncoding);
  }

  @Test
  public void testFlatColumnsPageV1() throws Exception {
    assertFlatColumnsRead(WriterVersion.PARQUET_1_0, isDictionaryEncoding);
  }

  @Test
  public void testFlatColumnsPageV2() throws Exception {
    assertFlatColumnsRead(WriterVersion.PARQUET_2_0, isDictionaryEncoding);
  }

  @Test
  public void testFlatDecimalPrecisionNarrowing() throws Exception {
    assertFlatDecimalNarrowingRead(WriterVersion.PARQUET_1_0, isDictionaryEncoding);
    assertFlatDecimalNarrowingRead(WriterVersion.PARQUET_2_0, isDictionaryEncoding);
  }

  @Test
  public void testDateRead() throws Exception {
    assertFlatDateRead(WriterVersion.PARQUET_1_0, isDictionaryEncoding);
    assertFlatDateRead(WriterVersion.PARQUET_2_0, isDictionaryEncoding);
  }

  @Test
  public void testStringAndBinaryRead() throws Exception {
    assertFlatStringRead(WriterVersion.PARQUET_1_0, isDictionaryEncoding);
    assertFlatStringRead(WriterVersion.PARQUET_2_0, isDictionaryEncoding);
  }

  @Test
  public void testFlatBooleanRead() throws Exception {
    assertFlatBooleanRead(WriterVersion.PARQUET_1_0, isDictionaryEncoding);
    assertFlatBooleanRead(WriterVersion.PARQUET_2_0, isDictionaryEncoding);
  }

  @Test
  public void testEmptyBatch() throws Exception {
    assertEmptyBatchRead(WriterVersion.PARQUET_1_0, isDictionaryEncoding);
    assertEmptyBatchRead(WriterVersion.PARQUET_2_0, isDictionaryEncoding);
  }

  @Test
  public void testRangeNulls() throws Exception {
    assertRangeNullsRead(isDictionaryEncoding);
  }

  @Test
  public void testInt96WriterZone() throws Exception {
    assertInt96WriterZoneRead(isDictionaryEncoding);
  }

  @Test
  public void testTimestampConversions() throws Exception {
    assertTimestampConversionsRead(WriterVersion.PARQUET_1_0, isDictionaryEncoding);
    assertTimestampConversionsRead(WriterVersion.PARQUET_2_0, isDictionaryEncoding);
  }

  @Test
  public void testRejectedTimestamp() throws Exception {
    assertRejectedTimestampRead(isDictionaryEncoding);
  }

  @Test
  public void testStructFieldNotRepeating() throws Exception {
    assertStructFieldNotRepeating(isDictionaryEncoding);
  }

  @Test
  public void testDictionaryRepeatingAcrossPages() throws Exception {
    assertDictionaryRepeatingAcrossPages();
  }

  @Test
  public void testDictionaryFallbackToPlain() throws Exception {
    assertDictionaryFallbackToPlainRead(WriterVersion.PARQUET_1_0);
    assertDictionaryFallbackToPlainRead(WriterVersion.PARQUET_2_0);
  }

  @Test
  public void testStructFieldNullsAtEveryLevel() throws Exception {
    assertStructFieldNullsAtEveryLevel(isDictionaryEncoding);
  }

  @Test
  public void decimalRead() throws Exception {
    decimalRead(isDictionaryEncoding);
    stringReadDecimal(isDictionaryEncoding);
  }

  @Test
  public void testDecimal64Read() throws Exception {
    decimal64Read(isDictionaryEncoding);
  }

  @Test
  public void testDecimal64ReadInt32() throws Exception {
    decimal64ReadInt32();
  }

  @Test
  public void testDecimal64ReadInt64() throws Exception {
    decimal64ReadInt64();
  }
}
