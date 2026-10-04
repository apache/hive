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
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.ZoneId;
import java.time.ZoneOffset;

/**
 * The updaters that read PLAIN pages in bulk; {@link ParquetVectorUpdaterFactory} lists the types each one reads.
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
 * <p>A REQUIRED column has no definition levels: every row has a value.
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
 *   2. expand    a   ?   b   c   ?   ?   d   e      each value moves out to its non-NULL row,
 *                    ^           ^   ^              walking from the last row back to the first
 *                    NULL rows: the value is undefined
 * }</pre>
 *
 * <p>The dense read is a branch-free copy from the page buffer. Step 2 only runs when the slice has NULLs. Walking
 * backwards lets the dense values and the final rows share one array. A row's value never comes from a later slot than
 * the row itself, so every slot a value is written to has already been read.
 *
 * <p>{@link BinaryUpdater} moves the {@code vector}, {@code start} and {@code length} entries together.
 * {@link RangeCheckedUpdater} moves the values in its own loop, so it can check each one on the way and NULL those the
 * Hive type can't hold. The timestamp updaters skip both steps: they read each value straight into its row, converting
 * it on the way.
 */
final class ParquetVectorUpdaters {

  private static final long NANOS_PER_SECOND = 1_000_000_000L;
  private static final long SECONDS_PER_DAY = 86_400;

  private ParquetVectorUpdaters() {
  }

  /** INT32 into INT, BIGINT or INTERVAL_YEAR_MONTH; INT64 into BIGINT or INTERVAL_YEAR_MONTH; BOOLEAN. */
  static final class LongUpdater implements ParquetVectorUpdater {
    private final PrimitiveTypeName physicalType;

    LongUpdater(PrimitiveTypeName physicalType) {
      this.physicalType = physicalType;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader plainReader) {
      long[] v = ((LongColumnVector) column).vector;
      switch (physicalType) {
        case INT32 -> plainReader.readIntegers(nonNull, v, offset);
        case INT64 -> plainReader.readLongs(nonNull, v, offset);
        default -> plainReader.readBooleans(nonNull, v, offset);
      }
      expandNonNullValues(v, column.isNull, total, nonNull, offset);
    }
  }

  /** INT32 into DATE, shifted from the hybrid to the proleptic Gregorian calendar unless the file is proleptic. */
  static final class DateUpdater implements ParquetVectorUpdater {
    private final boolean skipProlepticConversion;

    DateUpdater(boolean skipProlepticConversion) {
      this.skipProlepticConversion = skipProlepticConversion;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader plainReader) {
      long[] v = ((LongColumnVector) column).vector;
      plainReader.readIntegers(nonNull, v, offset);
      if (!skipProlepticConversion) {
        for (int i = offset; i < offset + nonNull; i++) {
          v[i] = CalendarUtils.convertDateToProleptic((int) v[i]);
        }
      }
      expandNonNullValues(v, column.isNull, total, nonNull, offset);
    }
  }

  /** FLOAT into FLOAT or DOUBLE, DOUBLE into DOUBLE. */
  static final class DoubleUpdater implements ParquetVectorUpdater {
    private final PrimitiveTypeName physicalType;

    DoubleUpdater(PrimitiveTypeName physicalType) {
      this.physicalType = physicalType;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader plainReader) {
      double[] v = ((DoubleColumnVector) column).vector;
      if (physicalType == PrimitiveTypeName.FLOAT) {
        plainReader.readFloats(nonNull, v, offset);
      } else {
        plainReader.readDoubles(nonNull, v, offset);
      }
      expandNonNullValues(v, column.isNull, total, nonNull, offset);
    }

    private static void expandNonNullValues(double[] v, boolean[] isNull, int total, int nonNull, int offset) {
      if (nonNull == total) {
        return;
      }
      int j = offset + nonNull - 1;
      for (int i = offset + total - 1; i >= offset; i--) {
        if (!isNull[i]) {
          v[i] = v[j--];
        }
      }
    }
  }

  /**
   * INT32, INT64 or big-endian FIXED_LEN_BYTE_ARRAY into a long-backed vector whose Hive type holds the values from
   * {@code min} to {@code max}; any other is NULL with value 0.
   */
  static final class RangeCheckedUpdater implements ParquetVectorUpdater {
    private final PrimitiveTypeName physicalType;
    private final int byteWidth;
    private final long min;
    private final long max;

    RangeCheckedUpdater(PrimitiveType parquetType, long min, long max) {
      this.physicalType = parquetType.getPrimitiveTypeName();
      this.byteWidth = parquetType.getTypeLength();
      this.min = min;
      this.max = max;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader plainReader) {
      long[] v = ((LongColumnVector) column).vector;
      switch (physicalType) {
        case INT32 -> plainReader.readIntegers(nonNull, v, offset);
        case INT64 -> plainReader.readLongs(nonNull, v, offset);
        default -> plainReader.readBigEndianLongs(nonNull, byteWidth, v, offset);
      }
      boolean outOfRange = false;
      if (nonNull == total) {
        for (int i = offset; i < offset + total; i++) {
          outOfRange |= v[i] < min || v[i] > max;
        }
      } else {
        // expandNonNullValues, checking each value on the way: one loop is faster than two
        boolean[] isNull = column.isNull;
        int j = offset + nonNull - 1;
        for (int i = offset + total - 1; i >= offset; i--) {
          if (!isNull[i]) {
            long x = v[j--];
            v[i] = x;
            outOfRange |= x < min || x > max;
          }
        }
      }
      if (outOfRange) {
        clearRowsOutOfRange(total, offset, column, v);
      }
    }

    private void clearRowsOutOfRange(int total, int offset, ColumnVector column, long[] v) {
      for (int i = offset; i < offset + total; i++) {
        if (!column.isNull[i] && (v[i] < min || v[i] > max)) {
          column.clearValue(i);
        }
      }
    }
  }

  /** BINARY into STRING, CHAR, VARCHAR or BINARY; only a UTF8 column truncates to the CHAR or VARCHAR length. */
  static final class BinaryUpdater implements ParquetVectorUpdater {
    private final int maxLength;

    /** @param maxLength the characters a value is truncated to, or -1 */
    BinaryUpdater(int maxLength) {
      this.maxLength = maxLength;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader plainReader) {
      BytesColumnVector c = (BytesColumnVector) column;
      plainReader.readBinaries(nonNull, c, offset, maxLength);
      if (nonNull == total) {
        return;
      }
      int j = offset + nonNull - 1;
      for (int i = offset + total - 1; i >= offset; i--) {
        if (!c.isNull[i]) {
          c.vector[i] = c.vector[j];
          c.start[i] = c.start[j];
          c.length[i] = c.length[j--];
        }
      }
    }
  }

  /** Reads a timestamp column, and converts the entries of its dictionary as the values of its PLAIN pages. */
  interface TimestampUpdater extends ParquetVectorUpdater {

    /** Converts {@code count} entries from id {@code from} on into the same rows of {@code entries}. */
    void convertEntries(Dictionary dictionary, int count, int from, TimestampColumnVector entries);
  }

  /**
   * INT64 TIMESTAMP_MILLIS, _MICROS or _NANOS into TIMESTAMP, as {@code ParquetTimestampUtils.getTimestamp} reads it:
   * the wall clock in UTC, or in the system zone when the value is adjusted to UTC.
   */
  static final class Int64TimestampUpdater implements TimestampUpdater {
    private final long unitsPerSecond;
    private final int nanosPerUnit;
    private final ZoneOffsets zone;

    Int64TimestampUpdater(TimestampLogicalTypeAnnotation timestamp) {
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
        VectorizedPlainValuesReader plainReader) {
      TimestampColumnVector c = (TimestampColumnVector) column;
      for (int i = offset; i < offset + total; i++) {
        if (!c.isNull[i]) {
          set(c, i, plainReader.readLong());
        }
      }
    }

    @Override
    public void convertEntries(Dictionary dictionary, int count, int from, TimestampColumnVector entries) {
      for (int id = from; id < from + count; id++) {
        set(entries, id, dictionary.decodeToLong(id));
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
   * that conversion. Legacy conversion only reaches this updater into UTC, where it changes nothing in that range.
   */
  static final class Int96TimestampUpdater implements TimestampUpdater {
    private static final long NANOS_PER_DAY = SECONDS_PER_DAY * NANOS_PER_SECOND;
    /** The Julian days of 1970-01-01, 1582-10-15 and 9999-12-31. */
    private static final int EPOCH_JULIAN_DAY = 2_440_588;
    private static final int FIRST_GREGORIAN_JULIAN_DAY = 2_299_161;
    private static final int LAST_JULIAN_DAY = 5_373_484;

    private final ZoneId targetZone;
    private final ZoneOffsets zone;
    private final boolean legacyConversion;

    Int96TimestampUpdater(ZoneId targetZone, boolean legacyConversion) {
      this.targetZone = targetZone;
      this.zone = offsetsUnlessUtc(targetZone);
      this.legacyConversion = legacyConversion;
    }

    @Override
    public void readValues(int total, int nonNull, int offset, ColumnVector column,
        VectorizedPlainValuesReader plainReader) {
      TimestampColumnVector c = (TimestampColumnVector) column;
      for (int i = offset; i < offset + total; i++) {
        if (!c.isNull[i]) {
          set(c, i, plainReader.readLong(), plainReader.readInt());
        }
      }
    }

    @Override
    public void convertEntries(Dictionary dictionary, int count, int from, TimestampColumnVector entries) {
      for (int id = from; id < from + count; id++) {
        ByteBuffer value = dictionary.decodeToBinary(id).toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
        set(entries, id, value.getLong(), value.getInt());
      }
    }

    private void set(TimestampColumnVector c, int row, long nanosOfDay, int julianDay) {
      long day = julianDay + Math.floorDiv(nanosOfDay, NANOS_PER_DAY);
      if (day >= FIRST_GREGORIAN_JULIAN_DAY && day <= LAST_JULIAN_DAY) {
        long nanoOfDay = Math.floorMod(nanosOfDay, NANOS_PER_DAY);
        setLocal(c, row, (day - EPOCH_JULIAN_DAY) * SECONDS_PER_DAY + nanoOfDay / NANOS_PER_SECOND,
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
  private static void expandNonNullValues(long[] v, boolean[] isNull, int total, int nonNull, int offset) {
    if (nonNull == total) {
      return;
    }
    int j = offset + nonNull - 1;
    for (int i = offset + total - 1; i >= offset; i--) {
      if (!isNull[i]) {
        v[i] = v[j--];
      }
    }
  }
}
