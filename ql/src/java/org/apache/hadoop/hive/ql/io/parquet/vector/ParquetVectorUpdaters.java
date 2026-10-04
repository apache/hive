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

import org.apache.hadoop.hive.common.type.CalendarUtils;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.io.parquet.timestamp.NanoTime;
import org.apache.hadoop.hive.ql.io.parquet.timestamp.NanoTimeUtils;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector.PrimitiveCategory;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.ZoneId;
import java.time.ZoneOffset;

/**
 * The updaters that read PLAIN pages in bulk, for the pairings of Parquet and Hive type that need no conversion per
 * value. There is one per family of Hive vector:
 *
 * <ul>
 *   <li>{@link LongUpdater}: INT32, INT64 and BOOLEAN into the long-backed vectors (INT, BIGINT, DATE, ...)</li>
 *   <li>{@link DoubleUpdater}: FLOAT and DOUBLE</li>
 *   <li>{@link Decimal64Updater}: decimals of at most 18 digits at the Hive scale, range-checked against the Hive
 *       precision</li>
 *   <li>{@link BinaryUpdater}: BINARY into STRING, CHAR, VARCHAR and BINARY</li>
 *   <li>{@link Int64TimestampUpdater} and {@link Int96TimestampUpdater}: INT64 and INT96 into TIMESTAMP, converted
 *       into the target zone by arithmetic</li>
 * </ul>
 *
 * <h2>Where the NULLs are</h2>
 *
 * <p>A Parquet data page stores NULL information and values in separate sections. The definition levels have one
 * entry per row, NULL rows included. A row whose level equals the column's maximum level has a value; a lower level
 * means NULL (for a struct field, it also says how deep the NULL is). The values section holds only the non-NULL
 * values, back to back, with nothing saying which row each one belongs to: the levels are the only map, read in
 * order.
 *
 * <pre>{@code
 *   DataPage
 *   +--------------------------------+--------------------------------+
 *   | definition levels (RLE/bits)   | values (PLAIN)                 |
 *   | 1  0  1  1  0  0  1  1         | a  b  c  d  e                  |
 *   +--------------------------------+--------------------------------+
 *     one per row                      only the non-NULL rows
 * }</pre>
 *
 * <p>A REQUIRED column has no definition levels: every row has a value. In a v1 page the levels come first, after a
 * 4-byte length; a v2 page stores them as a separate buffer.
 *
 * <h2>Filling a slice</h2>
 *
 * <p>A Hive vector has a slot per row instead: row {@code i} is at index {@code i}. Before an updater is called,
 * {@link VectorizedPrimitiveColumnReader} has decoded the slice's definition levels into {@code isNull} and counted
 * the non-NULL rows. The updater then turns the dense values into the per-row layout in two steps:
 *
 * <pre>{@code
 *   row          0   1   2   3   4   5   6   7
 *   level        1   0   1   1   0   0   1   1      decoded by the caller
 *   isNull       F   T   F   F   T   T   F   F      total = 8, nonNull = 5
 *
 *   1. dense     a   b   c   d   e   ?   ?   ?      one bulk read of nonNull values into the start of the slice
 *
 *   2. spread    a   ?   b   c   ?   ?   d   e      each value moves out to its non-NULL row,
 *                    ^           ^   ^              walking from the last row back to the first
 *                    NULL rows: the value is undefined
 * }</pre>
 *
 * <p>The dense read is a branch-free copy from the page buffer. The spread only runs when the slice has NULLs, so a
 * slice without NULLs costs that one copy and nothing more. Walking backwards lets the dense values and the final
 * rows share one array. A row's value never comes from a later slot than the row itself, so every slot a value is
 * written to has already been read.
 *
 * <p>{@link BinaryUpdater} moves the {@code vector}, {@code start} and {@code length} entries together.
 * {@link Decimal64Updater} moves the values in its own loop, so it can range-check each one on the way and NULL those
 * beyond the Hive precision. The timestamp updaters skip both steps: they read each value straight into its row,
 * converting it on the way.
 *
 * <p>Dictionary pages are decoded by the {@link DictionaryValues} subclass each updater extends. Their values section
 * holds dictionary ids instead of values, and is also only for the non-NULL rows.
 */
final class ParquetVectorUpdaters {

  private static final long NANOS_PER_SECOND = 1_000_000_000L;

  private ParquetVectorUpdaters() {
  }

  /** INT32 into INT, BIGINT, INTERVAL_YEAR_MONTH or DATE; INT64 into BIGINT or INTERVAL_YEAR_MONTH; BOOLEAN. */
  static final class LongUpdater extends DictionaryValues.Longs implements ParquetVectorUpdater {
    private final PrimitiveTypeName physical;
    private final boolean prolepticDates;

    LongUpdater(ParquetDataColumnReader dictionary, PrimitiveType type, TypeInfo hiveType,
        boolean skipProlepticConversion) {
      super(dictionary, type, hiveType, skipProlepticConversion);
      this.physical = type.getPrimitiveTypeName();
      this.prolepticDates = !skipProlepticConversion
          && ((PrimitiveTypeInfo) hiveType).getPrimitiveCategory() == PrimitiveCategory.DATE;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader values) {
      long[] v = ((LongColumnVector) column).vector;
      switch (physical) {
        case INT32 -> values.readIntegers(nonNull, v, offset);
        case INT64 -> values.readLongs(nonNull, v, offset);
        default -> values.readBooleans(nonNull, v, offset);
      }
      for (int i = offset; prolepticDates && i < offset + nonNull; i++) {
        v[i] = CalendarUtils.convertDateToProleptic((int) v[i]);
      }
      spread(v, column.isNull, total, nonNull, offset);
    }
  }

  /** FLOAT into FLOAT or DOUBLE, DOUBLE into DOUBLE. */
  static final class DoubleUpdater extends DictionaryValues.Doubles implements ParquetVectorUpdater {
    private final boolean isFloat;

    DoubleUpdater(ParquetDataColumnReader dictionary, PrimitiveType type, TypeInfo hiveType) {
      super(dictionary, type, hiveType);
      this.isFloat = type.getPrimitiveTypeName() == PrimitiveTypeName.FLOAT;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader values) {
      double[] v = ((DoubleColumnVector) column).vector;
      if (isFloat) {
        values.readFloats(nonNull, v, offset);
      } else {
        values.readDoubles(nonNull, v, offset);
      }
      spread(v, column.isNull, total, nonNull, offset);
    }
  }

  /**
   * DECIMAL into decimal64 at the file scale: the unscaled INT32, INT64 or big-endian FIXED_LEN_BYTE_ARRAY values; one
   * beyond the Hive precision is NULL with value 0.
   */
  static final class Decimal64Updater extends DictionaryValues.Decimal64s implements ParquetVectorUpdater {
    private final PrimitiveTypeName physical;
    private final int width;
    private final long absMax;

    Decimal64Updater(ParquetDataColumnReader dictionary, PrimitiveType type, TypeInfo hiveType) {
      super(dictionary, type, hiveType);
      this.physical = type.getPrimitiveTypeName();
      this.width = type.getTypeLength();
      this.absMax = HiveDecimalWritable.getDecimal64AbsMax(((DecimalTypeInfo) hiveType).getPrecision());
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader values) {
      long[] v = ((LongColumnVector) column).vector;
      switch (physical) {
        case INT32 -> values.readIntegers(nonNull, v, offset);
        case INT64 -> values.readLongs(nonNull, v, offset);
        default -> values.readBigEndianLongs(nonNull, width, v, offset);
      }
      // The range check rides on the spread, which visits every value anyway.
      boolean outOfRange = false;
      if (nonNull == total) {
        for (int i = offset; i < offset + total; i++) {
          outOfRange |= v[i] < -absMax || v[i] > absMax;
        }
      } else {
        boolean[] isNull = column.isNull;
        for (int i = offset + total - 1, j = offset + nonNull - 1; i >= offset; i--) {
          if (!isNull[i]) {
            long x = v[j--];
            v[i] = x;
            outOfRange |= x < -absMax || x > absMax;
          }
        }
      }
      if (outOfRange) {
        for (int i = offset; i < offset + total; i++) {
          if (!column.isNull[i] && (v[i] < -absMax || v[i] > absMax)) {
            v[i] = 0;
            PerValueUpdater.setNullValue(column, i);
          }
        }
      }
    }
  }

  /** BINARY into STRING, CHAR, VARCHAR or BINARY; only a UTF8 column truncates to the CHAR or VARCHAR length. */
  static final class BinaryUpdater extends DictionaryValues.Bytes implements ParquetVectorUpdater {
    private final int maxLength;

    BinaryUpdater(ParquetDataColumnReader dictionary, PrimitiveType type, TypeInfo hiveType, int maxLength) {
      super(dictionary, type, hiveType);
      this.maxLength = maxLength;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader values) {
      BytesColumnVector c = (BytesColumnVector) column;
      values.readBinary(nonNull, c, offset, maxLength);
      for (int i = offset + total - 1, j = offset + nonNull - 1; nonNull < total && i >= offset; i--) {
        if (!c.isNull[i]) {
          c.vector[i] = c.vector[j];
          c.start[i] = c.start[j];
          c.length[i] = c.length[j--];
        }
      }
    }
  }

  /**
   * INT64 TIMESTAMP_MILLIS, _MICROS or _NANOS into TIMESTAMP, as {@code ParquetTimestampUtils.getTimestamp} reads it:
   * the wall clock in UTC, or in the system zone when the value is adjusted to UTC. The dictionary converts the same
   * way.
   */
  static final class Int64TimestampUpdater extends DictionaryValues.Timestamps implements ParquetVectorUpdater {
    private final long unitsPerSecond;
    private final int nanosPerUnit;
    private final ZoneOffsets zone;

    Int64TimestampUpdater(ParquetDataColumnReader dictionary, PrimitiveType type, TypeInfo hiveType) {
      super(dictionary, type, hiveType);
      TimestampLogicalTypeAnnotation timestamp = (TimestampLogicalTypeAnnotation) type.getLogicalTypeAnnotation();
      this.unitsPerSecond = switch (timestamp.getUnit()) {
        case MILLIS -> 1_000L;
        case MICROS -> 1_000_000L;
        case NANOS -> NANOS_PER_SECOND;
      };
      this.nanosPerUnit = (int) (NANOS_PER_SECOND / unitsPerSecond);
      this.zone = timestamp.isAdjustedToUTC() ? offsetsUnlessUtc(ZoneId.systemDefault()) : null;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader values) {
      TimestampColumnVector c = (TimestampColumnVector) column;
      for (int i = offset; i < offset + total; i++) {
        if (!c.isNull[i]) {
          set(c, i, values.readLong());
        }
      }
    }

    @Override
    void convertEntries(int from, int count, ColumnVector entries, LongColumnVector identity) {
      Dictionary values = dictionary.getDictionary();
      for (int id = from; id < from + count; id++) {
        set((TimestampColumnVector) entries, id, values.decodeToLong(id));
      }
    }

    private void set(TimestampColumnVector c, int row, long value) {
      int nanos = (int) (Math.floorMod(value, unitsPerSecond) * nanosPerUnit);
      setLocal(c, row, Math.floorDiv(value, unitsPerSecond), nanos, zone);
    }
  }

  /**
   * INT96 into TIMESTAMP, as {@code NanoTimeUtils.getTimestamp} reads it into the target zone. From the Gregorian
   * switchover to the end of year 9999 a Julian day is a proleptic Gregorian day and the conversion is arithmetic; a
   * day outside that range, which the per-value conversion rebases from the hybrid calendar or rejects, goes through
   * that conversion. Legacy conversion only reaches this updater into UTC, where it changes nothing in that range. The
   * dictionary converts the same way.
   */
  static final class Int96TimestampUpdater extends DictionaryValues.Timestamps implements ParquetVectorUpdater {
    private static final long NANOS_PER_DAY = 86_400 * NANOS_PER_SECOND;
    /** The Julian days of 1970-01-01, 1582-10-15 and 9999-12-31. */
    private static final int EPOCH_JULIAN_DAY = 2_440_588;
    private static final int FIRST_GREGORIAN_JULIAN_DAY = 2_299_161;
    private static final int LAST_JULIAN_DAY = 5_373_484;

    private final ZoneId targetZone;
    private final ZoneOffsets zone;
    private final boolean legacyConversion;

    Int96TimestampUpdater(ParquetDataColumnReader dictionary, PrimitiveType type, TypeInfo hiveType, ZoneId targetZone,
        boolean legacyConversion) {
      super(dictionary, type, hiveType);
      this.targetZone = targetZone;
      this.zone = offsetsUnlessUtc(targetZone);
      this.legacyConversion = legacyConversion;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader values) {
      TimestampColumnVector c = (TimestampColumnVector) column;
      for (int i = offset; i < offset + total; i++) {
        if (!c.isNull[i]) {
          set(c, i, values.readLong(), values.readInt());
        }
      }
    }

    @Override
    void convertEntries(int from, int count, ColumnVector entries, LongColumnVector identity) {
      Dictionary values = dictionary.getDictionary();
      for (int id = from; id < from + count; id++) {
        ByteBuffer value = values.decodeToBinary(id).toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
        set((TimestampColumnVector) entries, id, value.getLong(), value.getInt());
      }
    }

    private void set(TimestampColumnVector c, int row, long nanosOfDay, int julianDay) {
      long day = julianDay + Math.floorDiv(nanosOfDay, NANOS_PER_DAY);
      if (day >= FIRST_GREGORIAN_JULIAN_DAY && day <= LAST_JULIAN_DAY) {
        long nanoOfDay = Math.floorMod(nanosOfDay, NANOS_PER_DAY);
        setLocal(c, row, (day - EPOCH_JULIAN_DAY) * 86_400 + nanoOfDay / NANOS_PER_SECOND,
            (int) (nanoOfDay % NANOS_PER_SECOND), zone);
      } else {
        c.set(row, NanoTimeUtils.getTimestamp(new NanoTime(julianDay, nanosOfDay), targetZone, legacyConversion)
            .toSqlTimestamp());
      }
    }
  }

  /** The offsets of a zone, or null for UTC. */
  private static ZoneOffsets offsetsUnlessUtc(ZoneId zone) {
    return zone.normalized().equals(ZoneOffset.UTC) ? null : new ZoneOffsets(zone.getRules());
  }

  /**
   * Sets row {@code i} to an instant as {@code java.sql.Timestamp} holds its wall clock in {@code zone}, UTC when null:
   * the floor millisecond and the nanos of the second. Leaving the range of a long throws, as the per-value path does.
   */
  private static void setLocal(TimestampColumnVector c, int i, long epochSecond, int nanos, ZoneOffsets zone) {
    // The instant's own millisecond: it fits a long even where the product wraps.
    long millis = epochSecond * 1000 + nanos / 1_000_000;
    c.time[i] = zone == null ? millis : Math.addExact(millis, zone.seconds(epochSecond) * 1000L);
    c.nanos[i] = nanos;
  }

  /** Moves the dense values {@code v[offset .. offset + nonNull)} out to the non-NULL rows, from the last one. */
  private static void spread(long[] v, boolean[] isNull, int total, int nonNull, int offset) {
    if (nonNull == total) {
      return;
    }
    for (int i = offset + total - 1, j = offset + nonNull - 1; i >= offset; i--) {
      if (!isNull[i]) {
        v[i] = v[j--];
      }
    }
  }

  private static void spread(double[] v, boolean[] isNull, int total, int nonNull, int offset) {
    if (nonNull == total) {
      return;
    }
    for (int i = offset + total - 1, j = offset + nonNull - 1; i >= offset; i--) {
      if (!isNull[i]) {
        v[i] = v[j--];
      }
    }
  }
}
