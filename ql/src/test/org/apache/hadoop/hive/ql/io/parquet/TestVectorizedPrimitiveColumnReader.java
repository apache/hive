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

import static org.apache.parquet.schema.LogicalTypeAnnotation.dateType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.intType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;
import static org.apache.parquet.schema.Types.optional;
import static org.apache.parquet.schema.Types.required;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.File;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.type.CalendarUtils;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DateColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.Decimal64ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DecimalColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.io.parquet.timestamp.NanoTime;
import org.apache.hadoop.hive.ql.io.parquet.timestamp.NanoTimeUtils;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetRowGroupDecoder.TimestampConversionOptions;
import org.apache.hadoop.hive.ql.io.parquet.vector.VectorizedPrimitiveColumnReader;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Writes columns to a Parquet file and reads them back through {@link VectorizedPrimitiveColumnReader}, with and
 * without dictionary encoding, in v1 and v2 pages.
 *
 * <p>A {@link Column} gives the value it writes at each row, and a test the value it expects to read there. Values are
 * compared as the objects {@link #valueAt} returns.
 */
@RunWith(Parameterized.class)
public class TestVectorizedPrimitiveColumnReader {

  private static final int ROWS = 20_000;
  private static final int PAGE_SIZE = 4 * 1024;
  /** Makes the columns whose cardinality grows past {@link #LOW_CARDINALITY_ROWS} fall back to PLAIN. */
  private static final int DICTIONARY_PAGE_SIZE = 2 * 1024;
  private static final int LOW_CARDINALITY_ROWS = 5_000;

  private static final int SMALL_BATCH = 333;
  private static final int NULL_EDGED_BATCH = 1_000;
  private static final int[] BATCH_SIZES = {SMALL_BATCH, NULL_EDGED_BATCH, VectorizedRowBatch.DEFAULT_SIZE};

  private static final int JULIAN_DAY_OF_EPOCH = 2_440_588;

  private static final TimestampConversionOptions DEFAULT_CONVERSIONS =
      new TimestampConversionOptions(false, null, false, true);

  @Parameterized.Parameters(name = "dictionary={0} {1}")
  public static List<Object[]> parameters() {
    List<Object[]> parameters = new ArrayList<>();
    for (WriterVersion version : WriterVersion.values()) {
      parameters.add(new Object[] {false, version});
      parameters.add(new Object[] {true, version});
    }
    return parameters;
  }

  @Parameterized.Parameter(0)
  public boolean dictionaryEncoding;
  @Parameterized.Parameter(1)
  public WriterVersion version;

  @Rule
  public TemporaryFolder folder = new TemporaryFolder();
  private final Configuration conf = new Configuration();

  /**
   * A column to write. {@code values} gives the value of a row, or null for a NULL: a Number (unscaled for a decimal),
   * a Boolean, the bytes of a BINARY or a NanoTime.
   */
  private record Column(PrimitiveType type, IntFunction<Object> values) {

    String name() {
      return type.getName();
    }

    void write(int row, Group group) {
      Object value = values.apply(row);
      if (value != null) {
        switch (type.getPrimitiveTypeName()) {
          case INT32 -> group.append(name(), ((Number) value).intValue());
          case INT64 -> group.append(name(), ((Number) value).longValue());
          case FLOAT -> group.append(name(), ((Number) value).floatValue());
          case DOUBLE -> group.append(name(), ((Number) value).doubleValue());
          case BOOLEAN -> group.append(name(), (Boolean) value);
          case BINARY -> group.append(name(), Binary.fromConstantByteArray((byte[]) value));
          case FIXED_LEN_BYTE_ARRAY -> group.append(name(), Binary.fromConstantByteArray(
              VectorizedColumnReaderTestBase.toFixedLenBytes((Long) value, type.getTypeLength())));
          case INT96 -> group.append(name(), ((NanoTime) value).toBinary());
        }
      }
    }
  }

  // Values of a row

  /** A pseudo-random number in {@code [0, bound)}, the same at every call for a row. */
  private static long random(int row, long bound) {
    return new SplittableRandom(row).nextLong(bound);
  }

  /** About 5 % of the values NULL, and the first and last ones of each batch of {@link #NULL_EDGED_BATCH} rows. */
  private static IntFunction<Object> withNulls(IntFunction<Object> values) {
    return row -> {
      int rowInBatch = row % NULL_EDGED_BATCH;
      boolean isNull = rowInBatch == 0 || rowInBatch == NULL_EDGED_BATCH - 1 || random(row, 20) == 0;
      return isNull ? null : values.apply(row);
    };
  }

  /** Few distinct numbers at first, then a new one at each row. */
  private static int growingCardinality(int row) {
    return row < LOW_CARDINALITY_ROWS ? row % 100 : row;
  }

  /** Empty strings, one to four byte characters, and strings longer than the CHAR and VARCHAR they are read as. */
  private static String text(int row) {
    if (row % 7 == 0) {
      return "";
    }
    return (row % 11 == 0 ? "é中😀" : "value") + growingCardinality(row);
  }

  private static byte[] utf8(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
  }

  /** Bytes that are not valid UTF-8. */
  private static byte[] notUtf8(int row) {
    int value = growingCardinality(row);
    return new byte[] {(byte) 0xFF, (byte) value, (byte) (value >>> Byte.SIZE), (byte) 0x80};
  }

  /** Days before and after the switch from the Julian to the Gregorian calendar in 1582. */
  private static int day(int row) {
    return row < LOW_CARDINALITY_ROWS ? (row % 40) * -6_000 : row * 40 - 300_000;
  }

  /** Stretches of true, and of true and false alternating, so an RLE page has both kinds of runs. */
  private static boolean flag(int row) {
    return (row / 64) % 3 == 0 || row % 2 == 0;
  }

  @Test
  public void testIntegers() throws IOException {
    Column nullable = new Column(optional(INT32).named("i32"), withNulls(row -> random(row, 50)));
    Column fallback = new Column(required(INT32).named("i32_fallback"), row -> growingCardinality(row));
    Column longs = new Column(optional(INT64).named("i64"), withNulls(row -> random(row, 100) * 1_000_000_007L));
    Column allNull = new Column(optional(INT32).named("all_null"), row -> null);
    Column constant = new Column(required(INT32).named("constant"), row -> 42);
    Path file = write(ROWS, nullable, fallback, longs, allNull, constant);

    assertReads(file, nullable, TypeInfoFactory.intTypeInfo, asLong(nullable));
    assertReads(file, fallback, TypeInfoFactory.longTypeInfo, asLong(fallback));
    assertReads(file, longs, TypeInfoFactory.longTypeInfo, asLong(longs));
    assertReads(file, allNull, TypeInfoFactory.intTypeInfo, row -> null);
    assertReads(file, constant, TypeInfoFactory.intTypeInfo, row -> 42L);
  }

  @Test
  public void testFloatingPoint() throws IOException {
    Column floats = new Column(optional(FLOAT).named("f"), withNulls(row -> random(row, 1_000_000) / 1_000f));
    Column doubles = new Column(optional(DOUBLE).named("d"), withNulls(row -> random(row, 100) * 1.25));
    Column signedZeros = new Column(required(DOUBLE).named("signed_zeros"), row -> row % 2 == 0 ? 0.0 : -0.0);
    Column nans = new Column(required(DOUBLE).named("nans"), row -> Double.NaN);
    Path file = write(ROWS, floats, doubles, signedZeros, nans);

    assertReads(file, floats, TypeInfoFactory.floatTypeInfo, asDouble(floats));
    assertReads(file, floats, TypeInfoFactory.doubleTypeInfo, asDouble(floats));
    assertReads(file, doubles, TypeInfoFactory.doubleTypeInfo, asDouble(doubles));
    assertReads(file, signedZeros, TypeInfoFactory.doubleTypeInfo, asDouble(signedZeros));
    assertReads(file, nans, TypeInfoFactory.doubleTypeInfo, asDouble(nans));
  }

  @Test
  public void testBooleans() throws IOException {
    Column nullable = new Column(optional(BOOLEAN).named("b"), withNulls(row -> flag(row)));
    Column notNull = new Column(required(BOOLEAN).named("b_required"), row -> flag(row));
    Path file = write(ROWS, nullable, notNull);

    for (Column column : List.of(nullable, notNull)) {
      assertReads(file, column, TypeInfoFactory.booleanTypeInfo,
          row -> column.values().apply(row) instanceof Boolean b ? (b ? 1L : 0L) : null);
    }
  }

  /** Each physical type of a decimal, into decimal64 and HiveDecimal vectors. */
  @Test
  public void testDecimals() throws IOException {
    Column int32 = new Column(optional(INT32).as(decimalType(2, 7)).named("dec_int32"),
        withNulls(row -> random(row, 10_000_000) - 5_000_000));
    Column int64 = new Column(optional(INT64).as(decimalType(3, 15)).named("dec_int64"),
        withNulls(row -> random(row, 1_000_000_000_000_000L) - 500_000_000_000_000L));
    Column fixed4 = new Column(optional(FIXED_LEN_BYTE_ARRAY).length(4).as(decimalType(2, 7)).named("dec_fixed4"),
        withNulls(row -> (random(row, 100) - 50) * 12_345L));
    Column fixed5 = new Column(optional(FIXED_LEN_BYTE_ARRAY).length(5).as(decimalType(3, 11)).named("dec_fixed5"),
        withNulls(row -> (random(row, 100) - 50) * 999_999_999L));
    Column fixed8 = new Column(optional(FIXED_LEN_BYTE_ARRAY).length(8).as(decimalType(4, 18)).named("dec_fixed8"),
        withNulls(row -> random(row, 1_000_000_000_000_000_000L) - 500_000_000_000_000_000L));
    Column constant = new Column(required(INT64).as(decimalType(2, 10)).named("dec_constant"), row -> 12_345L);
    Path file = write(ROWS, int32, int64, fixed4, fixed5, fixed8, constant);

    assertReadsDecimal(file, int32, 7, 2);
    assertReadsDecimal(file, int64, 15, 3);
    assertReadsDecimal(file, fixed4, 7, 2);
    assertReadsDecimal(file, fixed5, 11, 3);
    assertReadsDecimal(file, fixed8, 18, 4);
    assertReadsDecimal(file, constant, 10, 2);
  }

  /** A value beyond the precision of the Hive type is NULL, whether it is too large, too small or both occur. */
  @Test
  public void testDecimalsBeyondTheHivePrecision() throws IOException {
    Column bothSigns = new Column(optional(FIXED_LEN_BYTE_ARRAY).length(4).as(decimalType(2, 7)).named("both_signs"),
        withNulls(row -> (random(row, 100) - 50) * 12_345L));
    Column positive = new Column(required(INT64).as(decimalType(2, 10)).named("positive"),
        row -> row % 2 == 0 ? 99_999L : 100_000L);
    Column positiveOrNull = new Column(optional(INT64).as(decimalType(2, 10)).named("positive_or_null"),
        withNulls(positive.values()));
    Path file = write(ROWS, bothSigns, positive, positiveOrNull);

    assertReadsDecimal(file, bothSigns, 5, 2);
    assertReadsDecimal(file, positive, 5, 2);
    assertReadsDecimal(file, positiveOrNull, 5, 2);
  }

  /** Only a UTF8 column is truncated, and to a number of characters rather than bytes. */
  @Test
  public void testStrings() throws IOException {
    Column nullable = new Column(optional(BINARY).as(stringType()).named("s"), withNulls(row -> utf8(text(row))));
    Column notNull = new Column(required(BINARY).as(stringType()).named("s_required"), row -> utf8(text(row)));
    Column binary = new Column(optional(BINARY).named("bin"), withNulls(row -> notUtf8(row)));
    Path file = write(ROWS, nullable, notNull, binary);

    for (Column column : List.of(nullable, notNull)) {
      IntFunction<Object> truncated = row -> column.values().apply(row) == null ? null
          : ByteBuffer.wrap(utf8(text(row).codePoints().limit(5)
              .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append).toString()));
      assertReads(file, column, TypeInfoFactory.stringTypeInfo, asBytes(column));
      assertReads(file, column, TypeInfoFactory.binaryTypeInfo, asBytes(column));
      assertReads(file, column, TypeInfoFactory.getCharTypeInfo(5), truncated);
      assertReads(file, column, TypeInfoFactory.getVarcharTypeInfo(5), truncated);
    }
    assertReads(file, binary, TypeInfoFactory.binaryTypeInfo, asBytes(binary));
    assertReads(file, binary, TypeInfoFactory.getCharTypeInfo(2), asBytes(binary));
  }

  /** The days of a file in the hybrid calendar are shifted to the proleptic one. */
  @Test
  public void testDates() throws IOException {
    Column nullable = new Column(optional(INT32).as(dateType()).named("dt"), withNulls(row -> day(row)));
    Column notNull = new Column(required(INT32).as(dateType()).named("dt_required"), row -> day(row));
    Column constant = new Column(required(INT32).as(dateType()).named("dt_constant"), row -> -300_000);
    Path file = write(ROWS, nullable, notNull, constant);

    assertReads(file, constant, TypeInfoFactory.dateTypeInfo,
        row -> (long) CalendarUtils.convertDateToProleptic(-300_000));
    TimestampConversionOptions prolepticFile = new TimestampConversionOptions(false, null, true, true);
    for (Column column : List.of(nullable, notNull)) {
      assertReads(file, column, TypeInfoFactory.dateTypeInfo, asLong(column), prolepticFile);
      assertReads(file, column, TypeInfoFactory.dateTypeInfo, row -> column.values().apply(row) == null ? null
          : (long) CalendarUtils.convertDateToProleptic(day(row)));
    }
  }

  /** A value that the Hive type can't hold is NULL, with 0 in the vector. */
  @Test
  public void testValuesOutOfRange() throws IOException {
    Object[] longs = {1L, Integer.MAX_VALUE + 1L, -5L, Long.MIN_VALUE};
    Object[] doubles = {1.5, Double.MAX_VALUE, -2.25, -1e300};
    Object[] ints = {1, 200, -128, -129};
    // -1 and Integer.MIN_VALUE are 4294967295 and 2147483648
    Object[] unsigned = {7, -1, 100, Integer.MIN_VALUE};
    Column i64 = new Column(required(INT64).named("i64"), row -> longs[row % longs.length]);
    Column f64 = new Column(required(DOUBLE).named("f64"), row -> doubles[row % doubles.length]);
    Column i32 = new Column(required(INT32).named("i32"), row -> ints[row % ints.length]);
    Column u32 = new Column(required(INT32).as(intType(32, false)).named("u32"),
        row -> unsigned[row % unsigned.length]);
    Object[] beyondShort = {1, Short.MAX_VALUE + 1, -5, Short.MIN_VALUE - 1};
    Column i64Short = new Column(required(INT64).named("i64_short"), row -> beyondShort[row % beyondShort.length]);
    Column i32Short = new Column(required(INT32).named("i32_short"), row -> beyondShort[row % beyondShort.length]);
    Path file = write(ROWS, i64, f64, i32, u32, i64Short, i32Short);

    assertReads(file, i64, TypeInfoFactory.intTypeInfo, evenRows(asLong(i64)));
    assertReads(file, i64, TypeInfoFactory.shortTypeInfo, evenRows(asLong(i64)));
    assertReads(file, i64, TypeInfoFactory.byteTypeInfo, evenRows(asLong(i64)));
    assertReads(file, f64, TypeInfoFactory.floatTypeInfo, evenRows(asDouble(f64)));
    assertReads(file, i32, TypeInfoFactory.byteTypeInfo, evenRows(asLong(i32)));
    assertReads(file, i32, TypeInfoFactory.shortTypeInfo, asLong(i32));
    assertReads(file, i64Short, TypeInfoFactory.shortTypeInfo, evenRows(asLong(i64Short)));
    assertReads(file, i32Short, TypeInfoFactory.shortTypeInfo, evenRows(asLong(i32Short)));
    assertReads(file, u32, TypeInfoFactory.intTypeInfo, evenRows(asLong(u32)));
    assertReads(file, u32, TypeInfoFactory.longTypeInfo, evenRows(asLong(u32)));
    assertReads(file, u32, TypeInfoFactory.floatTypeInfo, evenRows(asDouble(u32)));
    assertReads(file, u32, TypeInfoFactory.doubleTypeInfo, evenRows(asDouble(u32)));

    try (ParquetFileReader fileReader = open(file)) {
      LongColumnVector vector = new LongColumnVector(longs.length);
      Arrays.fill(vector.vector, 42);
      columnReader(fileReader.readNextRowGroup(), i64, TypeInfoFactory.intTypeInfo, DEFAULT_CONVERSIONS)
          .readBatch(longs.length, vector, TypeInfoFactory.intTypeInfo);
      assertArrayEquals(new long[] {1, 0, -5, 0}, vector.vector);
    }
  }

  private static IntFunction<Object> evenRows(IntFunction<Object> values) {
    return row -> row % 2 == 0 ? values.apply(row) : null;
  }

  /** INT96 instants around daylight saving changes and calendar limits, against the conversion of each on its own. */
  @Test
  public void testInt96Timestamps() throws IOException {
    NanoTime[] instants = {
        int96("2021-03-14T09:59:59", 999_000_000), int96("2021-03-14T10:00:00", 0),
        int96("2021-03-14T10:30:00", 123_000), int96("2021-11-07T08:30:00", 0),
        int96("2021-11-07T09:00:00", 1_000_000), int96("2021-11-07T09:30:00", 999),
        int96("2021-03-28T00:59:59", 5), int96("2021-03-28T01:00:00", 0), int96("2021-10-31T00:30:00", 0),
        int96("2021-10-31T01:00:00", 0), int96("2021-10-31T01:30:00", 7), int96("1900-01-01T00:00:00", 0),
        int96("1883-11-18T12:00:00", 500_000_000), int96("1582-10-15T00:00:00", 0),
        int96("1000-06-15T12:34:56", 123_456_789), int96("1969-12-31T23:59:59", 999_999_999),
    };
    Column ts = new Column(optional(INT96).named("ts"), withNulls(row -> instants[row % instants.length]));
    Column constant = new Column(required(INT96).named("ts_constant"), row -> instants[0]);
    Path file = write(2 * VectorizedRowBatch.DEFAULT_SIZE, ts, constant);

    for (ZoneId zone : List.of(ZoneId.of("America/Los_Angeles"), ZoneId.of("Europe/Amsterdam"))) {
      for (boolean legacy : List.of(false, true)) {
        for (Column column : List.of(ts, constant)) {
          assertReads(file, column, TypeInfoFactory.timestampTypeInfo,
              row -> column.values().apply(row) instanceof NanoTime instant
                  ? NanoTimeUtils.getTimestamp(instant, zone, legacy).toSqlTimestamp() : null,
              new TimestampConversionOptions(false, zone, false, legacy));
        }
      }
    }
  }

  private static NanoTime int96(String utc, int nanos) {
    long seconds = LocalDateTime.parse(utc).toEpochSecond(ZoneOffset.UTC);
    long secondsPerDay = TimeUnit.DAYS.toSeconds(1);
    return new NanoTime(JULIAN_DAY_OF_EPOCH + (int) Math.floorDiv(seconds, secondsPerDay),
        TimeUnit.SECONDS.toNanos(Math.floorMod(seconds, secondsPerDay)) + nanos);
  }

  /** A timestamp that the conversion rejects fails the batch that reads it, not the ones before. */
  @Test
  public void testRejectedTimestamp() throws IOException {
    int batchSize = 100;
    // the Julian February 29, 1500, which the proleptic Gregorian calendar doesn't have
    NanoTime rejected = new NanoTime(2_268_992, 0);
    NanoTime accepted = int96("2020-06-01T00:00:00", 0);
    Column ts = new Column(required(INT96).named("ts"), row -> row == batchSize + 50 ? rejected : accepted);
    Path file = write(2 * batchSize, ts);

    TypeInfo timestamp = TypeInfoFactory.timestampTypeInfo;
    try (ParquetFileReader fileReader = open(file)) {
      VectorizedPrimitiveColumnReader reader = columnReader(fileReader.readNextRowGroup(), ts, timestamp,
          new TimestampConversionOptions(false, ZoneOffset.UTC, false, false));
      TimestampColumnVector vector = new TimestampColumnVector(batchSize);
      reader.readBatch(batchSize, vector, timestamp);
      assertEquals(NanoTimeUtils.getTimestamp(accepted, ZoneOffset.UTC, false).toSqlTimestamp(),
          valueAt(vector, batchSize - 1));
      DateTimeException e =
          assertThrows(DateTimeException.class, () -> reader.readBatch(batchSize, vector, timestamp));
      assertEquals("Invalid date 'February 29' as '1500' is not a leap year", e.getMessage());
    }
  }

  /** A batch repeats when all its rows hold one value, whichever pages they are in. */
  @Test
  public void testRepeatingAcrossPages() throws IOException {
    int pageRows = 300;
    int batchSize = pageRows * 3 / 2;
    // pages of 7, 7 and 8; the first batch ends in the middle of the second page
    Column k = new Column(required(INT32).named("k"), row -> row < 2 * pageRows ? 7 : 8);
    MessageType schema = new MessageType("m", k.type());
    Path file = newFile();
    try (ParquetWriter<Group> writer = writer(file, schema).withPageRowCountLimit(pageRows).build()) {
      writeRows(writer, schema, 3 * pageRows, k);
    }
    try (ParquetFileReader fileReader = open(file)) {
      assertEquals(pageRows, fileReader.readNextRowGroup()
          .getPageReader(schema.getColumns().get(0)).readPage().getValueCount());
    }
    assertReads(file, k, TypeInfoFactory.intTypeInfo, asLong(k), DEFAULT_CONVERSIONS, false, batchSize);
  }

  /** The columns of growing cardinality have both kinds of pages, so {@link #assertReads} reads across the switch. */
  @Test
  public void testDictionaryFallback() throws IOException {
    assumeTrue(dictionaryEncoding);
    Column ints = new Column(required(INT32).named("i"), row -> growingCardinality(row));
    Column strings = new Column(required(BINARY).as(stringType()).named("s"), row -> utf8(text(row)));
    Path file = write(ROWS, ints, strings);

    try (ParquetFileReader fileReader = open(file)) {
      fileReader.getFooter().getBlocks().get(0).getColumns().forEach(chunk -> {
        assertTrue(chunk.toString(), chunk.getEncodingStats().hasDictionaryEncodedPages());
        assertTrue(chunk.toString(), chunk.getEncodingStats().hasNonDictionaryEncodedPages());
      });
    }
    assertReads(file, ints, TypeInfoFactory.intTypeInfo, asLong(ints));
    assertReads(file, strings, TypeInfoFactory.stringTypeInfo, asBytes(strings));
  }

  /** A batch of no rows reads nothing and leaves the flags of the vector. */
  @Test
  public void testEmptyBatch() throws IOException {
    // a batch of strings that has rows is never flagged repeating
    Column strings = new Column(optional(BINARY).as(stringType()).named("s"), row -> utf8(text(row)));
    Path file = write(1, strings);

    try (ParquetFileReader fileReader = open(file)) {
      BytesColumnVector vector = new BytesColumnVector();
      vector.isRepeating = true;
      columnReader(fileReader.readNextRowGroup(), strings, TypeInfoFactory.stringTypeInfo, DEFAULT_CONVERSIONS)
          .readBatch(0, vector, TypeInfoFactory.stringTypeInfo);
      assertTrue(vector.noNulls);
      assertTrue(vector.isRepeating);
    }
  }

  // Writing

  private Path newFile() throws IOException {
    return new Path(new File(folder.newFolder(), "test.parquet").toURI());
  }

  private ExampleParquetWriter.Builder writer(Path file, MessageType schema) {
    return ExampleParquetWriter.builder(file).withConf(conf).withType(schema).withWriterVersion(version)
        .withDictionaryEncoding(dictionaryEncoding).withDictionaryPageSize(DICTIONARY_PAGE_SIZE)
        .withPageSize(PAGE_SIZE);
  }

  private static void writeRows(ParquetWriter<Group> writer, MessageType schema, int rows, Column... columns)
      throws IOException {
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    for (int row = 0; row < rows; row++) {
      Group group = groups.newGroup();
      for (Column column : columns) {
        column.write(row, group);
      }
      writer.write(group);
    }
  }

  private Path write(int rows, Column... columns) throws IOException {
    MessageType schema =
        new MessageType("m", Arrays.stream(columns).map(Column::type).toArray(PrimitiveType[]::new));
    Path file = newFile();
    try (ParquetWriter<Group> writer = writer(file, schema).build()) {
      writeRows(writer, schema, rows, columns);
    }
    return file;
  }

  // Reading

  private ParquetFileReader open(Path file) throws IOException {
    return ParquetFileReader.open(HadoopInputFile.fromPath(file, conf));
  }

  private static VectorizedPrimitiveColumnReader columnReader(PageReadStore rowGroup, Column column, TypeInfo hiveType,
      TimestampConversionOptions conversions) throws IOException {
    ColumnDescriptor descriptor = new MessageType("m", column.type()).getColumns().get(0);
    return new VectorizedPrimitiveColumnReader(descriptor, rowGroup.getPageReader(descriptor), conversions,
        column.type(), hiveType);
  }

  private static ColumnVector newVector(TypeInfo hiveType, boolean decimal64, int size) {
    return switch (((PrimitiveTypeInfo) hiveType).getPrimitiveCategory()) {
      case FLOAT, DOUBLE -> new DoubleColumnVector(size);
      case STRING, CHAR, VARCHAR, BINARY -> new BytesColumnVector(size);
      case DATE -> new DateColumnVector(size);
      case TIMESTAMP -> new TimestampColumnVector(size);
      case DECIMAL -> {
        DecimalTypeInfo decimal = (DecimalTypeInfo) hiveType;
        yield decimal64 ? new Decimal64ColumnVector(size, decimal.getPrecision(), decimal.getScale())
            : new DecimalColumnVector(size, decimal.getPrecision(), decimal.getScale());
      }
      default -> new LongColumnVector(size);
    };
  }

  /** The value of a row as a Long (unscaled for a decimal64), Double, HiveDecimal, ByteBuffer or Timestamp, or null. */
  private static Object valueAt(ColumnVector vector, int row) {
    if (vector.isNull[row]) {
      return null;
    }
    return switch (vector) {
      case LongColumnVector v -> v.vector[row];
      case DoubleColumnVector v -> v.vector[row];
      case DecimalColumnVector v -> v.vector[row].getHiveDecimal();
      case BytesColumnVector v -> ByteBuffer.wrap(v.vector[row], v.start[row], v.length[row]);
      case TimestampColumnVector v -> {
        java.sql.Timestamp timestamp = new java.sql.Timestamp(v.time[row]);
        timestamp.setNanos(v.nanos[row]);
        yield timestamp;
      }
      default -> throw new IllegalArgumentException(vector.getClass().getName());
    };
  }

  private static IntFunction<Object> asLong(Column column) {
    return row -> column.values().apply(row) instanceof Number n ? n.longValue() : null;
  }

  private static IntFunction<Object> asDouble(Column column) {
    return row -> column.values().apply(row) instanceof Number n ? n.doubleValue() : null;
  }

  private static IntFunction<Object> asBytes(Column column) {
    return row -> column.values().apply(row) instanceof byte[] b ? ByteBuffer.wrap(b) : null;
  }

  private void assertReads(Path file, Column column, TypeInfo hiveType, IntFunction<Object> expected)
      throws IOException {
    assertReads(file, column, hiveType, expected, DEFAULT_CONVERSIONS);
  }

  private void assertReads(Path file, Column column, TypeInfo hiveType, IntFunction<Object> expected,
      TimestampConversionOptions conversions) throws IOException {
    assertReads(file, column, hiveType, expected, conversions, false, BATCH_SIZES);
  }

  /** Reads a decimal of the file's scale into decimal64 and HiveDecimal vectors. */
  private void assertReadsDecimal(Path file, Column column, int precision, int scale) throws IOException {
    TypeInfo hiveType = TypeInfoFactory.getDecimalTypeInfo(precision, scale);
    BigInteger limit = BigInteger.TEN.pow(precision);
    IntFunction<Object> unscaled = row -> column.values().apply(row) instanceof Number n
        && BigInteger.valueOf(n.longValue()).abs().compareTo(limit) < 0 ? n.longValue() : null;
    assertReads(file, column, hiveType, unscaled, DEFAULT_CONVERSIONS, true, BATCH_SIZES);
    assertReads(file, column, hiveType,
        row -> unscaled.apply(row) instanceof Long n ? HiveDecimal.create(BigInteger.valueOf(n), scale) : null);
  }

  private static void assertProlepticCalendar(String label, ColumnVector vector) {
    switch (vector) {
      case DateColumnVector dates -> assertTrue(label, dates.isUsingProlepticCalendar());
      case TimestampColumnVector timestamps -> assertTrue(label, timestamps.usingProlepticCalendar());
      default -> { }
    }
  }

  /** Reads the column into one vector in batches of each size, and compares every row and the flags of every batch. */
  private void assertReads(Path file, Column column, TypeInfo hiveType, IntFunction<Object> expected,
      TimestampConversionOptions conversions, boolean decimal64, int... batchSizes) throws IOException {
    for (int batchSize : batchSizes) {
      String label = column.name() + " as " + hiveType + " in batches of " + batchSize + ", row ";
      try (ParquetFileReader fileReader = open(file)) {
        PageReadStore rowGroup = fileReader.readNextRowGroup();
        VectorizedPrimitiveColumnReader reader = columnReader(rowGroup, column, hiveType, conversions);
        ColumnVector vector = newVector(hiveType, decimal64, batchSize);
        int rows = (int) rowGroup.getRowCount();
        for (int first = 0; first < rows; first += batchSize) {
          int size = Math.min(batchSize, rows - first);
          vector.reset();
          vector.isRepeating = true;
          reader.readBatch(size, vector, hiveType);

          Set<Object> distinct = new HashSet<>();
          for (int i = 0; i < size; i++) {
            Object value = expected.apply(first + i);
            distinct.add(value);
            Object actual = valueAt(vector, i);
            if (!Objects.equals(value, actual)) {
              assertEquals(label + (first + i), value, actual);
            }
          }
          assertEquals(label + first + " noNulls", !distinct.contains(null), vector.noNulls);
          boolean canRepeat = !(vector instanceof BytesColumnVector || vector instanceof DecimalColumnVector);
          assertEquals(label + first + " isRepeating",
              canRepeat && distinct.size() == 1 && vector.noNulls, vector.isRepeating);
          assertProlepticCalendar(label + first, vector);
        }
        assertEquals("row groups", 1, fileReader.getRowGroups().size());
      }
    }
  }
}
