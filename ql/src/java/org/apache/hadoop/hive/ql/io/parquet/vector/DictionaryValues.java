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

import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DateColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.Decimal64ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DecimalColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetRowGroupDecoder.TimestampConversionOptions;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.values.ValuesReader;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.PrimitiveType;

import java.io.IOException;
import java.util.BitSet;

/**
 * The dictionary of a column chunk, converted once to the Hive type and copied into each batch by id.
 *
 * <p>A dictionary-encoded column stores each distinct value once and, per non-NULL row, a small id. For an INT64 column
 * read as INT:
 *
 * <pre>{@code
 *   dictionary        0 = 7    1 = 5000000000    2 = 42
 *   entries           0 = 7    1 = NULL          2 = 42      each entry converted once: 5000000000 doesn't fit an INT
 *
 *   ids of the rows   2   0   0   1
 *   rows              42  7   7   NULL                       row = entries[id]
 * }</pre>
 *
 * <p>The entries are converted at the first dictionary page by {@link PerValueReader}, which reads them as it reads the
 * values of a page, so both follow the same conversion rules. A row whose entry is NULL is NULL. An entry whose
 * conversion throws fails the rows that read it; one that no row reads doesn't fail the query.
 *
 * <p>There is a subclass per kind of Hive vector. It also sets up the vector for a batch ({@link #beginBatch}) and
 * tells whether a batch repeats one value ({@link #isBatchRepeating}), whatever encoding its rows came from.
 */
abstract class DictionaryValues {

  final Dictionary dictionary;
  private final PerValueReader entryReader;
  private boolean isConverted;
  /** The converted entries, unless {@link #setEntries} keeps them in another form. */
  ColumnVector entries;
  /** The ids of the entries whose conversion throws, or null if there are none. */
  private BitSet failedEntryIds;

  /** @param dictionary null if the column chunk has none */
  DictionaryValues(Dictionary dictionary, PerValueReader entryReader) {
    this.dictionary = dictionary;
    this.entryReader = entryReader;
  }

  /** @param plainUpdater the updater of the PLAIN pages, or null; that of a timestamp converts the entries too */
  static DictionaryValues create(Dictionary dictionary, PrimitiveType parquetType, TypeInfo hiveType,
      TimestampConversionOptions conversionOptions, ColumnVector column, ParquetVectorUpdater plainUpdater)
      throws IOException {
    PerValueReader entryReader = new PerValueReader(parquetType, hiveType, conversionOptions);
    return switch (((PrimitiveTypeInfo) hiveType).getPrimitiveCategory()) {
      case BOOLEAN, BYTE, SHORT, INT, LONG, INTERVAL_YEAR_MONTH -> new Longs(dictionary, entryReader);
      case DATE -> new Dates(dictionary, entryReader);
      case FLOAT, DOUBLE -> new Doubles(dictionary, entryReader);
      case STRING, CHAR, VARCHAR, BINARY -> new Bytes(dictionary, entryReader);
      case DECIMAL -> column instanceof Decimal64ColumnVector
          ? new Decimal64s(dictionary, entryReader, (DecimalTypeInfo) hiveType)
          : new Decimals(dictionary, entryReader, PerValueReader.parquetDecimalType(parquetType, hiveType));
      case TIMESTAMP ->
          new Timestamps(dictionary, entryReader, (ParquetVectorUpdaters.TimestampUpdater) plainUpdater);
      default -> throw new IOException("Unsupported type: " + parquetType);
    };
  }

  /** Sets up what the vector carries for a whole batch: its calendar, or its decimal precision and scale. */
  void beginBatch(ColumnVector column) {
  }

  /**
   * Fills the non-NULL rows of {@code [offset, offset + total)} from {@code ids[0 .. nonNull)}, one id per non-NULL row
   * in row order.
   */
  final void decodeDictionaryIds(int total, int nonNull, int offset, ColumnVector column, int[] ids)
      throws IOException {
    if (!isConverted) {
      convertAllEntries();
      isConverted = true;
    }
    if (failedEntryIds != null) {
      throwIfFailed(nonNull, ids);
    }
    copyEntriesToRows(total, nonNull, offset, column, ids);
  }

  private void convertAllEntries() throws IOException {
    int size = dictionary.getMaxId() + 1;
    ColumnVector convertedEntries = newEntryVector(size);
    try {
      convertEntries(size, 0, convertedEntries);
    } catch (RuntimeException e) {
      failedEntryIds = new BitSet(size);
      for (int id = 0; id < size; id++) {
        try {
          convertEntries(1, id, convertedEntries);
        } catch (RuntimeException entryError) {
          failedEntryIds.set(id);
        }
      }
    }
    setEntries(convertedEntries);
  }

  /** Converts {@code count} entries from id {@code from} on into the same rows of {@code target}. */
  void convertEntries(int count, int from, ColumnVector target) throws IOException {
    entryReader.setSource(new DictionaryEntriesReader(dictionary, from));
    entryReader.readValues(count, from, target);
  }

  /** Converts the first failed entry that a row reads once more, which throws its error. */
  private void throwIfFailed(int nonNull, int[] ids) throws IOException {
    for (int i = 0; i < nonNull; i++) {
      if (failedEntryIds.get(ids[i])) {
        convertEntries(1, ids[i], newEntryVector(ids[i] + 1));
      }
    }
  }

  abstract ColumnVector newEntryVector(int size);

  /** Sets the entries that {@link #copyEntriesToRows} copies. */
  void setEntries(ColumnVector convertedEntries) {
    entries = convertedEntries;
  }

  /** Copies the entries into the rows, as {@link #decodeDictionaryIds} describes. */
  abstract void copyEntriesToRows(int total, int nonNull, int offset, ColumnVector column, int[] ids);

  /** Whether the {@code total} rows of a batch, none of them NULL, hold a single value. */
  abstract boolean isBatchRepeating(ColumnVector column, int total);

  /** NULLs the rows of {@code [offset, offset + total)} whose entry is NULL. */
  final void clearRowsOfNullEntries(int total, int offset, ColumnVector column, int[] ids) {
    if (entries.noNulls) {
      return;
    }
    int j = 0;
    for (int i = offset; i < offset + total; i++) {
      if (!column.isNull[i] && entries.isNull[ids[j++]]) {
        column.clearValue(i);
      }
    }
  }

  /** The entries of a dictionary in id order, read as the values of a page. */
  private static final class DictionaryEntriesReader extends ValuesReader {
    private final Dictionary dictionary;
    private int id;

    DictionaryEntriesReader(Dictionary dictionary, int id) {
      this.dictionary = dictionary;
      this.id = id;
    }

    @Override
    public int readInteger() {
      return dictionary.decodeToInt(id++);
    }

    @Override
    public long readLong() {
      return dictionary.decodeToLong(id++);
    }

    @Override
    public float readFloat() {
      return dictionary.decodeToFloat(id++);
    }

    @Override
    public double readDouble() {
      return dictionary.decodeToDouble(id++);
    }

    @Override
    public boolean readBoolean() {
      return dictionary.decodeToBoolean(id++);
    }

    @Override
    public Binary readBytes() {
      return dictionary.decodeToBinary(id++);
    }

    @Override
    public void skip() {
      id++;
    }
  }

  /** Long vectors: BOOLEAN, TINYINT, SMALLINT, INT, BIGINT and INTERVAL_YEAR_MONTH. */
  static class Longs extends DictionaryValues {

    Longs(Dictionary dictionary, PerValueReader entryReader) {
      super(dictionary, entryReader);
    }

    @Override
    ColumnVector newEntryVector(int size) {
      return new LongColumnVector(size);
    }

    @Override
    void copyEntriesToRows(int total, int nonNull, int offset, ColumnVector column, int[] ids) {
      long[] e = ((LongColumnVector) entries).vector;
      long[] v = ((LongColumnVector) column).vector;
      if (nonNull == total) {
        for (int i = 0; i < total; i++) {
          v[offset + i] = e[ids[i]];
        }
      } else {
        int j = 0;
        for (int i = offset; i < offset + total; i++) {
          if (!column.isNull[i]) {
            v[i] = e[ids[j++]];
          }
        }
      }
      clearRowsOfNullEntries(total, offset, column, ids);
    }

    @Override
    boolean isBatchRepeating(ColumnVector column, int total) {
      long[] v = ((LongColumnVector) column).vector;
      for (int i = 1; i < total; i++) {
        if (v[i] != v[0]) {
          return false;
        }
      }
      return true;
    }
  }

  /** Date vectors, in the proleptic Gregorian calendar. */
  static final class Dates extends Longs {

    Dates(Dictionary dictionary, PerValueReader entryReader) {
      super(dictionary, entryReader);
    }

    @Override
    void beginBatch(ColumnVector column) {
      ((DateColumnVector) column).setUsingProlepticCalendar(true);
    }

    @Override
    ColumnVector newEntryVector(int size) {
      return new DateColumnVector(size);
    }
  }

  /** Decimal64 vectors, at the Hive precision and scale: the file's may not fit a long. */
  static final class Decimal64s extends Longs {
    private final DecimalTypeInfo hiveDecimalType;

    Decimal64s(Dictionary dictionary, PerValueReader entryReader, DecimalTypeInfo hiveDecimalType) {
      super(dictionary, entryReader);
      this.hiveDecimalType = hiveDecimalType;
    }

    @Override
    void beginBatch(ColumnVector column) {
      Decimal64ColumnVector c = (Decimal64ColumnVector) column;
      c.precision = (short) hiveDecimalType.getPrecision();
      c.scale = (short) hiveDecimalType.getScale();
    }

    @Override
    ColumnVector newEntryVector(int size) {
      return new Decimal64ColumnVector(size, hiveDecimalType.getPrecision(), hiveDecimalType.getScale());
    }
  }

  /** Double vectors: FLOAT and DOUBLE. */
  static final class Doubles extends DictionaryValues {

    Doubles(Dictionary dictionary, PerValueReader entryReader) {
      super(dictionary, entryReader);
    }

    @Override
    ColumnVector newEntryVector(int size) {
      return new DoubleColumnVector(size);
    }

    @Override
    void copyEntriesToRows(int total, int nonNull, int offset, ColumnVector column, int[] ids) {
      double[] e = ((DoubleColumnVector) entries).vector;
      double[] v = ((DoubleColumnVector) column).vector;
      if (nonNull == total) {
        for (int i = 0; i < total; i++) {
          v[offset + i] = e[ids[i]];
        }
      } else {
        int j = 0;
        for (int i = offset; i < offset + total; i++) {
          if (!column.isNull[i]) {
            v[i] = e[ids[j++]];
          }
        }
      }
      clearRowsOfNullEntries(total, offset, column, ids);
    }

    /** Compares the bits: 0.0 and -0.0 are equal doubles but different values. */
    @Override
    boolean isBatchRepeating(ColumnVector column, int total) {
      double[] v = ((DoubleColumnVector) column).vector;
      long first = Double.doubleToLongBits(v[0]);
      for (int i = 1; i < total; i++) {
        if (Double.doubleToLongBits(v[i]) != first) {
          return false;
        }
      }
      return true;
    }
  }

  /**
   * Bytes vectors: STRING, CHAR, VARCHAR and BINARY. The bytes of the entries are packed into one array, and a row
   * references its entry there: {@code entries} may spread them over several arrays, which costs a load more per row.
   * The array outlives the dictionary page, which may be a cache buffer.
   */
  static final class Bytes extends DictionaryValues {
    private byte[] packedEntries;
    /** Where each entry starts in {@link #packedEntries}, and where the last one ends. */
    private int[] entryOffsets;

    Bytes(Dictionary dictionary, PerValueReader entryReader) {
      super(dictionary, entryReader);
    }

    @Override
    ColumnVector newEntryVector(int size) {
      BytesColumnVector vector = new BytesColumnVector(size);
      vector.init();
      return vector;
    }

    @Override
    void setEntries(ColumnVector convertedEntries) {
      BytesColumnVector e = (BytesColumnVector) convertedEntries;
      entryOffsets = new int[e.vector.length + 1];
      for (int id = 0; id < e.vector.length; id++) {
        entryOffsets[id + 1] = entryOffsets[id] + e.length[id];
      }
      packedEntries = new byte[entryOffsets[e.vector.length]];
      for (int id = 0; id < e.vector.length; id++) {
        // a failed entry has no value
        if (e.vector[id] != null) {
          System.arraycopy(e.vector[id], e.start[id], packedEntries, entryOffsets[id], e.length[id]);
        }
      }
    }

    @Override
    void copyEntriesToRows(int total, int nonNull, int offset, ColumnVector column, int[] ids) {
      BytesColumnVector c = (BytesColumnVector) column;
      boolean[] isNull = c.isNull;
      byte[][] vector = c.vector;
      int[] start = c.start;
      int[] length = c.length;
      byte[] packed = packedEntries;
      int[] offsets = entryOffsets;
      int j = 0;
      for (int i = offset; i < offset + total; i++) {
        if (!isNull[i]) {
          int id = ids[j++];
          // Storing a reference has a GC barrier, and the rows of a reused vector mostly hold this one already.
          if (vector[i] != packed) {
            vector[i] = packed;
          }
          start[i] = offsets[id];
          length[i] = offsets[id + 1] - offsets[id];
        }
      }
    }

    /** Strings are not compared. */
    @Override
    boolean isBatchRepeating(ColumnVector column, int total) {
      return false;
    }
  }

  /** HiveDecimal vectors, at the file precision and scale. */
  static final class Decimals extends DictionaryValues {
    private final DecimalTypeInfo parquetDecimalType;

    Decimals(Dictionary dictionary, PerValueReader entryReader, DecimalTypeInfo parquetDecimalType) {
      super(dictionary, entryReader);
      this.parquetDecimalType = parquetDecimalType;
    }

    @Override
    void beginBatch(ColumnVector column) {
      DecimalColumnVector c = (DecimalColumnVector) column;
      c.precision = (short) parquetDecimalType.getPrecision();
      c.scale = (short) parquetDecimalType.getScale();
    }

    @Override
    ColumnVector newEntryVector(int size) {
      return new DecimalColumnVector(size, parquetDecimalType.getPrecision(), parquetDecimalType.getScale());
    }

    @Override
    void copyEntriesToRows(int total, int nonNull, int offset, ColumnVector column, int[] ids) {
      DecimalColumnVector e = (DecimalColumnVector) entries;
      DecimalColumnVector c = (DecimalColumnVector) column;
      int j = 0;
      for (int i = offset; i < offset + total; i++) {
        if (!c.isNull[i]) {
          int id = ids[j++];
          if (e.isNull[id]) {
            c.clearValue(i);
          } else {
            c.vector[i].set(e.vector[id]);
          }
        }
      }
    }

    /** HiveDecimals are not compared. */
    @Override
    boolean isBatchRepeating(ColumnVector column, int total) {
      return false;
    }
  }

  /** Timestamp vectors, in the proleptic Gregorian calendar. */
  static final class Timestamps extends DictionaryValues {
    /** Converts the entries as it converts the PLAIN pages, or null if both are converted per value. */
    private final ParquetVectorUpdaters.TimestampUpdater updater;

    Timestamps(Dictionary dictionary, PerValueReader entryReader, ParquetVectorUpdaters.TimestampUpdater updater) {
      super(dictionary, entryReader);
      this.updater = updater;
    }

    @Override
    void convertEntries(int count, int from, ColumnVector target) throws IOException {
      if (updater == null) {
        super.convertEntries(count, from, target);
      } else {
        updater.convertEntries(dictionary, count, from, (TimestampColumnVector) target);
      }
    }

    @Override
    void beginBatch(ColumnVector column) {
      ((TimestampColumnVector) column).setUsingProlepticCalendar(true);
    }

    @Override
    ColumnVector newEntryVector(int size) {
      return new TimestampColumnVector(size);
    }

    @Override
    void copyEntriesToRows(int total, int nonNull, int offset, ColumnVector column, int[] ids) {
      TimestampColumnVector e = (TimestampColumnVector) entries;
      TimestampColumnVector c = (TimestampColumnVector) column;
      int j = 0;
      for (int i = offset; i < offset + total; i++) {
        if (!c.isNull[i]) {
          int id = ids[j++];
          c.time[i] = e.time[id];
          c.nanos[i] = e.nanos[id];
        }
      }
    }

    @Override
    boolean isBatchRepeating(ColumnVector column, int total) {
      TimestampColumnVector c = (TimestampColumnVector) column;
      for (int i = 1; i < total; i++) {
        if (c.time[i] != c.time[0] || c.nanos[i] != c.nanos[0]) {
          return false;
        }
      }
      return true;
    }
  }
}
