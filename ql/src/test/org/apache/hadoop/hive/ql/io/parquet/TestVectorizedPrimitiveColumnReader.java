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
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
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
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.Stream;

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
import org.apache.hadoop.hive.ql.io.parquet.timestamp.ParquetTimestampUtils;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetRowGroupDecoder.TimestampConversionOptions;
import org.apache.hadoop.hive.ql.io.parquet.vector.VectorizedPrimitiveColumnReader;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.After;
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

  private static final int[] BATCH_SIZES = {333, VectorizedRowBatch.DEFAULT_SIZE};

  /** Characters of 2, 3 and 4 bytes in UTF-8. */
  private static final String MULTI_BYTE_CHARACTERS = "é中😀";

  private static final int JULIAN_DAY_OF_EPOCH = 2_440_588;
  /** The Julian February 29, 1500, which the proleptic Gregorian calendar doesn't have. */
  private static final NanoTime JULIAN_LEAP_DAY = new NanoTime(2_268_992, 0);
  private static final long NANOS_PER_SECOND = TimeUnit.SECONDS.toNanos(1);
  private static final long SECONDS_PER_DAY = TimeUnit.DAYS.toSeconds(1);

  private static final int TIMESTAMP_ROWS = LOW_CARDINALITY_ROWS + 3_000;
  /** With and without daylight saving. */
  private static final List<ZoneId> SYSTEM_ZONES = List.of(ZoneId.of("America/Los_Angeles"), ZoneId.of("UTC"));
  /**
   * Either side of the switch to the Gregorian calendar, before standard time zones, just below the epoch, across
   * daylight saving changes in Los Angeles and Amsterdam, past the last change in the zone rules, the last one that
   * nanoseconds hold, and either side of the end of year 9999.
   */
  private static final Instant[] EDGE_INSTANTS = Stream.of(
      "0001-01-01T00:00:00Z", "1000-06-15T12:34:56.123456789Z",
      "1582-10-04T23:59:59.999999999Z", "1582-10-14T23:00:00.000000001Z", "1582-10-15T00:00:00Z",
      "1883-11-18T12:00:00.500Z", "1900-01-01T00:00:00Z",
      "1969-12-31T23:59:59.999999999Z", "1969-12-31T23:59:59.000001Z", "1970-01-01T00:00:00Z",
      "2021-03-14T09:59:59.999Z", "2021-03-14T10:00:00Z", "2021-03-14T10:30:00.000123Z",
      "2021-03-28T00:59:59.000000005Z", "2021-03-28T01:00:00Z",
      "2021-10-31T00:30:00Z", "2021-10-31T01:00:00Z", "2021-10-31T01:30:00.000000007Z",
      "2021-11-07T08:30:00Z", "2021-11-07T09:00:00.001Z", "2021-11-07T09:30:00.000000999Z",
      "2038-06-01T12:00:00.000000042Z", "2262-04-11T23:47:16.854775807Z",
      "9999-12-31T23:59:59.999999999Z", "+10000-01-01T00:00:00Z")
      .map(Instant::parse).toArray(Instant[]::new);

  private static final TimestampConversionOptions DEFAULT_CONVERSION_OPTIONS =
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

  @Rule
  public TemporaryFolder folder = new TemporaryFolder();
  private final Configuration conf = new Configuration();
  private final TimeZone systemZone = TimeZone.getDefault();
  private final boolean dictionaryEncoding;
  private final WriterVersion version;

  public TestVectorizedPrimitiveColumnReader(boolean dictionaryEncoding, WriterVersion version) {
    this.dictionaryEncoding = dictionaryEncoding;
    this.version = version;
  }

  @After
  public void restoreSystemZone() {
    TimeZone.setDefault(systemZone);
  }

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
          default -> throw new IllegalArgumentException(type.toString());
        }
      }
    }
  }

  // Values of a row

  /** A pseudo-random number in {@code [0, bound)}, the same at every call for a row. */
  private static long random(int row, long bound) {
    return new SplittableRandom(row).nextLong(bound);
  }

  /** About 5 % of the values NULL. */
  private static IntFunction<Object> withNulls(IntFunction<Object> values) {
    return row -> random(row, 20) == 0 ? null : values.apply(row);
  }

  /** Few distinct numbers at first, then a new one at each row. */
  private static int growingCardinality(int row) {
    return row < LOW_CARDINALITY_ROWS ? row % 100 : row;
  }

  /** Empty strings, and strings of more characters than the CHAR and VARCHAR they are read as. */
  private static String text(int row) {
    if (row % 7 == 0) {
      return "";
    }
    return (row % 11 == 0 ? MULTI_BYTE_CHARACTERS : "value") + growingCardinality(row);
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
    Column ints = new Column(optional(INT32).named("i32"), withNulls(row -> random(row, 50)));
    Column longs = new Column(optional(INT64).named("i64"), withNulls(row -> random(row, 100) * 1_000_000_007L));
    Column allNull = new Column(optional(INT32).named("all_null"), row -> null);
    Column constant = new Column(required(INT32).named("constant"), row -> 42);
    Path file = write(ROWS, ints, longs, allNull, constant);

    assertReads(file, ints, TypeInfoFactory.intTypeInfo, asLong(ints));
    assertReads(file, ints, TypeInfoFactory.longTypeInfo, asLong(ints));
    assertReads(file, longs, TypeInfoFactory.longTypeInfo, asLong(longs));
    assertReads(file, allNull, TypeInfoFactory.intTypeInfo, row -> null);
    assertReads(file, constant, TypeInfoFactory.intTypeInfo, row -> 42L);
  }

  @Test
  public void testFloatingPoint() throws IOException {
    Column floats = new Column(optional(FLOAT).named("f"), withNulls(row -> random(row, 1_000_000) / 1_000f));
    Column doubles = new Column(optional(DOUBLE).named("d"), withNulls(row -> random(row, 100) * 1.25));
    Column signedZeros = new Column(required(DOUBLE).named("signed_zeros"), row -> row % 2 == 0 ? 0.0 : -0.0);
    Path file = write(ROWS, floats, doubles, signedZeros);

    assertReads(file, floats, TypeInfoFactory.floatTypeInfo, asDouble(floats));
    assertReads(file, floats, TypeInfoFactory.doubleTypeInfo, asDouble(floats));
    assertReads(file, doubles, TypeInfoFactory.doubleTypeInfo, asDouble(doubles));
    assertReads(file, signedZeros, TypeInfoFactory.doubleTypeInfo, asDouble(signedZeros));
  }

  @Test
  public void testBooleans() throws IOException {
    Column booleans = new Column(optional(BOOLEAN).named("b"), withNulls(row -> flag(row)));
    Path file = write(ROWS, booleans);

    assertReads(file, booleans, TypeInfoFactory.booleanTypeInfo,
        row -> booleans.values().apply(row) instanceof Boolean b ? (b ? 1L : 0L) : null);
  }

  /** Each physical type of a decimal, into decimal64 and HiveDecimal vectors. */
  @Test
  public void testDecimals() throws IOException {
    Column int32 = new Column(optional(INT32).as(decimalType(2, 7)).named("dec_int32"),
        withNulls(row -> random(row, 10_000_000) - 5_000_000));
    Column int64 = new Column(optional(INT64).as(decimalType(3, 15)).named("dec_int64"),
        withNulls(row -> random(row, 1_000_000_000_000_000L) - 500_000_000_000_000L));
    Column fixed = new Column(optional(FIXED_LEN_BYTE_ARRAY).length(5).as(decimalType(3, 11)).named("dec_fixed"),
        withNulls(row -> random(row, 100_000_000_000L) - 50_000_000_000L));
    Column constant = new Column(required(INT64).as(decimalType(2, 10)).named("dec_constant"), row -> 12_345L);
    Path file = write(ROWS, int32, int64, fixed, constant);

    assertReadsDecimal(file, int32, 7, 2);
    assertReadsDecimal(file, int64, 15, 3);
    assertReadsDecimal(file, fixed, 11, 3);
    assertReadsDecimal(file, constant, 10, 2);
  }

  /** A value beyond the precision of the Hive type is NULL, whether it is too large or too small. */
  @Test
  public void testDecimalsBeyondTheHivePrecision() throws IOException {
    for (long outermost : new long[] {99_999, -99_999}) {
      IntFunction<Object> values = cycle(outermost, outermost + Long.signum(outermost));
      Column decimals = new Column(required(INT64).as(decimalType(2, 10)).named("dec"), values);
      Column nullable = new Column(optional(INT64).as(decimalType(2, 10)).named("dec_or_null"), withNulls(values));
      Path file = write(ROWS, decimals, nullable);

      assertReadsDecimal(file, decimals, 5, 2);
      assertReadsDecimal(file, nullable, 5, 2);
    }
  }

  /** Only a UTF8 column is truncated, and to a number of characters rather than bytes. */
  @Test
  public void testStrings() throws IOException {
    Column nullable = new Column(optional(BINARY).as(stringType()).named("s"), withNulls(row -> utf8(text(row))));
    Column notNull = new Column(required(BINARY).as(stringType()).named("s_required"), row -> utf8(text(row)));
    Column binary = new Column(optional(BINARY).named("bin"), withNulls(row -> notUtf8(row)));
    Path file = write(ROWS, nullable, notNull, binary);

    IntFunction<Object> truncated = row -> nullable.values().apply(row) == null ? null
        : ByteBuffer.wrap(utf8(text(row).codePoints().limit(5)
            .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append).toString()));
    assertReads(file, nullable, TypeInfoFactory.stringTypeInfo, asBytes(nullable));
    assertReads(file, nullable, TypeInfoFactory.getCharTypeInfo(5), truncated);
    assertReads(file, nullable, TypeInfoFactory.getVarcharTypeInfo(5), truncated);
    assertReads(file, notNull, TypeInfoFactory.stringTypeInfo, asBytes(notNull));
    assertReads(file, binary, TypeInfoFactory.binaryTypeInfo, asBytes(binary));
    assertReads(file, binary, TypeInfoFactory.getCharTypeInfo(2), asBytes(binary));
  }

  /** The days of a file in the hybrid calendar are shifted to the proleptic one. */
  @Test
  public void testDates() throws IOException {
    Column dates = new Column(optional(INT32).as(dateType()).named("dt"), withNulls(row -> day(row)));
    Path file = write(ROWS, dates);

    assertReads(file, dates, TypeInfoFactory.dateTypeInfo, row -> dates.values().apply(row) == null ? null
        : (long) CalendarUtils.convertDateToProleptic(day(row)));
    assertReads(file, dates, TypeInfoFactory.dateTypeInfo, asLong(dates),
        new TimestampConversionOptions(false, null, true, true));
  }

  /** A value that the Hive type can't hold is NULL, with 0 in the vector. */
  @Test
  public void testValuesOutOfRange() throws IOException {
    Column beyondInt = new Column(required(INT64).named("beyond_int"),
        cycle(1L, Integer.MAX_VALUE + 1L, -5L, Integer.MIN_VALUE - 1L));
    Column beyondShort = new Column(required(INT64).named("beyond_short"),
        cycle(1, Short.MAX_VALUE + 1, -5, Short.MIN_VALUE - 1));
    Column beyondByte = new Column(required(INT32).named("beyond_byte"),
        cycle(1, Byte.MAX_VALUE + 1, -5, Byte.MIN_VALUE - 1));
    Column beyondFloat = new Column(required(DOUBLE).named("beyond_float"),
        cycle(1.5, Double.MAX_VALUE, -2.25, -Double.MAX_VALUE));
    // -1 and Integer.MIN_VALUE are 4294967295 and 2147483648
    Column unsigned = new Column(required(INT32).as(intType(32, false)).named("unsigned"),
        cycle(7, -1, 100, Integer.MIN_VALUE));
    Path file = write(ROWS, beyondInt, beyondShort, beyondByte, beyondFloat, unsigned);

    assertReads(file, beyondInt, TypeInfoFactory.intTypeInfo, nullAtOddRows(asLong(beyondInt)));
    assertReads(file, beyondShort, TypeInfoFactory.shortTypeInfo, nullAtOddRows(asLong(beyondShort)));
    assertReads(file, beyondByte, TypeInfoFactory.byteTypeInfo, nullAtOddRows(asLong(beyondByte)));
    assertReads(file, beyondFloat, TypeInfoFactory.floatTypeInfo, nullAtOddRows(asDouble(beyondFloat)));
    assertReads(file, unsigned, TypeInfoFactory.intTypeInfo, nullAtOddRows(asLong(unsigned)));
    assertReads(file, unsigned, TypeInfoFactory.longTypeInfo, nullAtOddRows(asLong(unsigned)));
    assertReads(file, unsigned, TypeInfoFactory.doubleTypeInfo, nullAtOddRows(asDouble(unsigned)));

    try (ParquetFileReader fileReader = open(file)) {
      LongColumnVector vector = new LongColumnVector(4);
      columnReader(fileReader.readNextRowGroup(), beyondInt, TypeInfoFactory.intTypeInfo, DEFAULT_CONVERSION_OPTIONS)
          .readBatch(4, vector, TypeInfoFactory.intTypeInfo);
      assertArrayEquals(new long[] {1, 0, -5, 0}, vector.vector);
    }
  }

  private static IntFunction<Object> cycle(Object... values) {
    return row -> values[row % values.length];
  }

  private static IntFunction<Object> nullAtOddRows(IntFunction<Object> values) {
    return row -> row % 2 == 0 ? values.apply(row) : null;
  }

  /** The edge instants while the dictionary fills, then also random ones from 1900 to 2100. */
  private static Instant instant(int row) {
    if (row < LOW_CARDINALITY_ROWS || row % 101 == 0) {
      return EDGE_INSTANTS[row % EDGE_INSTANTS.length];
    }
    SplittableRandom random = new SplittableRandom(row);
    long from = Instant.parse("1900-01-01T00:00:00Z").getEpochSecond();
    long to = Instant.parse("2100-01-01T00:00:00Z").getEpochSecond();
    return Instant.ofEpochSecond(random.nextLong(from, to), random.nextLong(NANOS_PER_SECOND));
  }

  private static NanoTime int96(Instant instant) {
    long seconds = instant.getEpochSecond();
    return new NanoTime(JULIAN_DAY_OF_EPOCH + (int) Math.floorDiv(seconds, SECONDS_PER_DAY),
        Math.floorMod(seconds, SECONDS_PER_DAY) * NANOS_PER_SECOND + instant.getNano());
  }

  /** Some values a day early with more than a day of nanos, and some a day late with negative nanos. */
  private static NanoTime int96(int row) {
    NanoTime value = int96(instant(row));
    int days = row % 97 == 0 ? -1 : row % 89 == 0 ? 1 : 0;
    return new NanoTime(value.getJulianDay() + days,
        value.getTimeOfDayNanos() - days * SECONDS_PER_DAY * NANOS_PER_SECOND);
  }

  /** An instant that nanoseconds can't hold, before 1677 or after 2262, keeps only its nanos of the second. */
  private static long int64(Instant instant, LogicalTypeAnnotation.TimeUnit unit) {
    long seconds = instant.getEpochSecond();
    return switch (unit) {
      case MILLIS -> instant.toEpochMilli();
      case MICROS -> seconds * 1_000_000 + instant.getNano() / 1_000;
      case NANOS -> (Math.abs(seconds) <= Long.MAX_VALUE / NANOS_PER_SECOND ? seconds * NANOS_PER_SECOND : 0)
          + instant.getNano();
    };
  }

  /** INT96 in every zone and setting of the reader, against the conversion of each value on its own. */
  @Test
  public void testInt96Timestamps() throws IOException {
    NanoTime repeated = int96(Instant.parse("2021-03-14T10:30:00.000123Z"));
    ZoneId amsterdam = ZoneId.of("Europe/Amsterdam");
    List<Column> columns = List.of(
        new Column(optional(INT96).named("ts"), withNulls(TestVectorizedPrimitiveColumnReader::int96)),
        new Column(required(INT96).named("ts_constant"), row -> repeated));
    Path file = write(TIMESTAMP_ROWS, columns.toArray(Column[]::new));

    for (ZoneId zone : SYSTEM_ZONES) {
      TimeZone.setDefault(TimeZone.getTimeZone(zone));
      for (boolean legacy : List.of(false, true)) {
        for (Column column : columns) {
          assertReadsInt96(file, column, new TimestampConversionOptions(false, null, false, legacy), zone);
          assertReadsInt96(file, column, new TimestampConversionOptions(true, amsterdam, false, legacy),
              ZoneOffset.UTC);
          for (ZoneId writerZone : List.of(amsterdam, ZoneId.of("UTC"))) {
            assertReadsInt96(file, column, new TimestampConversionOptions(false, writerZone, false, legacy),
                writerZone);
          }
        }
      }
    }
  }

  /** The legacy conversion accepts the Julian February 29, 1500, which the other one rejects. */
  @Test
  public void testInt96JulianLeapDay() throws IOException {
    Column ts = new Column(required(INT96).named("ts"), row -> JULIAN_LEAP_DAY);
    assertReadsInt96(write(1, ts), ts, new TimestampConversionOptions(true, null, false, true), ZoneOffset.UTC);
  }

  private void assertReadsInt96(Path file, Column column, TimestampConversionOptions conversionOptions, ZoneId zone)
      throws IOException {
    assertReads(file, column, TypeInfoFactory.timestampTypeInfo,
        row -> column.values().apply(row) instanceof NanoTime value
            ? NanoTimeUtils.getTimestamp(value, zone, conversionOptions.legacyConversionEnabled()).toSqlTimestamp()
            : null,
        conversionOptions);
  }

  /** INT64 in every unit, adjusted to UTC and not, against the conversion of each value on its own. */
  @Test
  public void testInt64Timestamps() throws IOException {
    List<Column> columns = new ArrayList<>();
    for (LogicalTypeAnnotation.TimeUnit unit : LogicalTypeAnnotation.TimeUnit.values()) {
      for (boolean adjustedToUtc : List.of(false, true)) {
        columns.add(new Column(
            optional(INT64).as(timestampType(adjustedToUtc, unit)).named("ts_" + unit + "_" + adjustedToUtc),
            withNulls(row -> int64(instant(row), unit))));
      }
    }
    LogicalTypeAnnotation micros = timestampType(false, LogicalTypeAnnotation.TimeUnit.MICROS);
    columns.add(new Column(required(INT64).as(micros).named("ts_constant"), row -> 1_600_000_000_123_456L));
    columns.add(new Column(required(INT64).as(micros).named("ts_same_millisecond"),
        row -> 1_600_000_000_123_000L + row % 2));
    LogicalTypeAnnotation millis = timestampType(false, LogicalTypeAnnotation.TimeUnit.MILLIS);
    columns.add(new Column(required(INT64).as(millis).named("ts_extremes"), cycle(Long.MIN_VALUE, Long.MAX_VALUE)));
    Path file = write(TIMESTAMP_ROWS, columns.toArray(Column[]::new));

    for (ZoneId zone : SYSTEM_ZONES) {
      TimeZone.setDefault(TimeZone.getTimeZone(zone));
      for (Column column : columns) {
        TimestampLogicalTypeAnnotation type =
            (TimestampLogicalTypeAnnotation) column.type().getLogicalTypeAnnotation();
        assertReads(file, column, TypeInfoFactory.timestampTypeInfo,
            row -> column.values().apply(row) instanceof Long value
                ? ParquetTimestampUtils.getTimestamp(value, type.getUnit(), type.isAdjustedToUTC()).toSqlTimestamp()
                : null);
      }
    }
  }

  /** A timestamp that the conversion rejects fails the batch that reads it, not the ones before. */
  @Test
  public void testRejectedTimestamp() throws IOException {
    Instant accepted = Instant.parse("2020-06-01T00:00:00Z");
    PrimitiveType int96 = required(INT96).named("ts");
    Function<Object, java.sql.Timestamp> convertInt96 =
        value -> NanoTimeUtils.getTimestamp((NanoTime) value, ZoneOffset.UTC, false).toSqlTimestamp();
    assertRejected(int96, int96(accepted), JULIAN_LEAP_DAY, convertInt96);
    assertRejected(int96, int96(accepted), new NanoTime(Integer.MAX_VALUE, 0), convertInt96);

    // the largest number of milliseconds overflows east of UTC, the smallest one west of it
    LogicalTypeAnnotation.TimeUnit millis = LogicalTypeAnnotation.TimeUnit.MILLIS;
    PrimitiveType int64 = required(INT64).as(timestampType(true, millis)).named("ts");
    Function<Object, java.sql.Timestamp> convertInt64 =
        value -> ParquetTimestampUtils.getTimestamp((Long) value, millis, true).toSqlTimestamp();
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
    assertRejected(int64, int64(accepted, millis), Long.MAX_VALUE, convertInt64);
    TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
    assertRejected(int64, int64(accepted, millis), Long.MIN_VALUE, convertInt64);
  }

  private void assertRejected(PrimitiveType type, Object accepted, Object rejected,
      Function<Object, java.sql.Timestamp> conversion) throws IOException {
    int batchSize = 100;
    Column ts = new Column(type, row -> row == batchSize + 50 ? rejected : accepted);
    Path file = write(2 * batchSize, ts);
    RuntimeException expected = assertThrows(RuntimeException.class, () -> conversion.apply(rejected));

    TypeInfo timestamp = TypeInfoFactory.timestampTypeInfo;
    try (ParquetFileReader fileReader = open(file)) {
      VectorizedPrimitiveColumnReader reader = columnReader(fileReader.readNextRowGroup(), ts, timestamp,
          new TimestampConversionOptions(false, ZoneOffset.UTC, false, false));
      TimestampColumnVector vector = new TimestampColumnVector(batchSize);
      reader.readBatch(batchSize, vector, timestamp);
      assertEquals(conversion.apply(accepted), valueAt(vector, batchSize - 1));
      RuntimeException e = assertThrows(RuntimeException.class, () -> reader.readBatch(batchSize, vector, timestamp));
      assertEquals(expected.toString(), e.toString());
    }
  }

  /** A column chunk whose dictionary grows too large goes on with PLAIN pages; batches read across the switch. */
  @Test
  public void testDictionaryFallback() throws IOException {
    assumeTrue(dictionaryEncoding);
    Column ints = new Column(required(INT32).named("i"), row -> growingCardinality(row));
    Path file = write(ROWS, ints);

    try (ParquetFileReader fileReader = open(file)) {
      EncodingStats pages = fileReader.getFooter().getBlocks().get(0).getColumns().get(0).getEncodingStats();
      assertTrue(pages.hasDictionaryEncodedPages());
      assertTrue(pages.hasNonDictionaryEncodedPages());
    }
    assertReads(file, ints, TypeInfoFactory.intTypeInfo, asLong(ints));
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
      columnReader(fileReader.readNextRowGroup(), strings, TypeInfoFactory.stringTypeInfo, DEFAULT_CONVERSION_OPTIONS)
          .readBatch(0, vector, TypeInfoFactory.stringTypeInfo);
      assertTrue(vector.noNulls);
      assertTrue(vector.isRepeating);
    }
  }

  // Writing

  private Path write(int rows, Column... columns) throws IOException {
    MessageType schema =
        new MessageType("m", Arrays.stream(columns).map(Column::type).toArray(PrimitiveType[]::new));
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    Path file = new Path(new File(folder.newFolder(), "test.parquet").toURI());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file).withConf(conf).withType(schema)
        .withWriterVersion(version).withDictionaryEncoding(dictionaryEncoding)
        .withDictionaryPageSize(DICTIONARY_PAGE_SIZE).withPageSize(PAGE_SIZE).build()) {
      for (int row = 0; row < rows; row++) {
        Group group = groups.newGroup();
        for (Column column : columns) {
          column.write(row, group);
        }
        writer.write(group);
      }
    }
    return file;
  }

  // Reading

  private ParquetFileReader open(Path file) throws IOException {
    return ParquetFileReader.open(HadoopInputFile.fromPath(file, conf));
  }

  private static VectorizedPrimitiveColumnReader columnReader(PageReadStore rowGroup, Column column, TypeInfo hiveType,
      TimestampConversionOptions conversionOptions) throws IOException {
    ColumnDescriptor descriptor = new MessageType("m", column.type()).getColumns().get(0);
    return new VectorizedPrimitiveColumnReader(descriptor, rowGroup.getPageReader(descriptor), conversionOptions,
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
        assertEquals("the millisecond in time[] and in nanos[]", timestamp.getTime(), v.time[row]);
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
    assertReads(file, column, hiveType, expected, DEFAULT_CONVERSION_OPTIONS);
  }

  private void assertReads(Path file, Column column, TypeInfo hiveType, IntFunction<Object> expected,
      TimestampConversionOptions conversionOptions) throws IOException {
    assertReads(file, column, hiveType, expected, conversionOptions, false);
  }

  /** Reads a decimal of the file's scale into decimal64 and HiveDecimal vectors. */
  private void assertReadsDecimal(Path file, Column column, int precision, int scale) throws IOException {
    TypeInfo hiveType = TypeInfoFactory.getDecimalTypeInfo(precision, scale);
    BigInteger limit = BigInteger.TEN.pow(precision);
    IntFunction<Object> unscaled = row -> column.values().apply(row) instanceof Number n
        && BigInteger.valueOf(n.longValue()).abs().compareTo(limit) < 0 ? n.longValue() : null;
    assertReads(file, column, hiveType, unscaled, DEFAULT_CONVERSION_OPTIONS, true);
    assertReads(file, column, hiveType,
        row -> unscaled.apply(row) instanceof Long n ? HiveDecimal.create(BigInteger.valueOf(n), scale) : null);
  }

  private static void assertProlepticCalendar(String label, ColumnVector vector) {
    if (vector instanceof DateColumnVector dates) {
      assertTrue(label, dates.isUsingProlepticCalendar());
    } else if (vector instanceof TimestampColumnVector timestamps) {
      assertTrue(label, timestamps.usingProlepticCalendar());
    }
  }

  /** Reads the column into one vector in batches of each size, and compares every row and the flags of every batch. */
  private void assertReads(Path file, Column column, TypeInfo hiveType, IntFunction<Object> expected,
      TimestampConversionOptions conversionOptions, boolean decimal64) throws IOException {
    for (int batchSize : BATCH_SIZES) {
      String label = column.name() + " as " + hiveType + " in batches of " + batchSize + ", row ";
      try (ParquetFileReader fileReader = open(file)) {
        PageReadStore rowGroup = fileReader.readNextRowGroup();
        VectorizedPrimitiveColumnReader reader = columnReader(rowGroup, column, hiveType, conversionOptions);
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
