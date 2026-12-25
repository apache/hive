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
import org.apache.hadoop.hive.common.type.CalendarUtils;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetRowGroupDecoder.TimestampConversionOptions;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.parquet.column.values.ValuesReader;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;

import java.io.IOException;

/**
 * Reads values one at a time through a {@link ParquetDataColumnReader}, which converts each to the Hive type; part of
 * the code is referred from Apache Spark and Apache Parquet. The values are those of a data page, or the entries of a
 * dictionary ({@link DictionaryValues}).
 *
 * <p>A value the Hive type can't hold, which {@code isValid} tells after each read, is NULL.
 *
 * <p>The loops read from local variables, as the JVM would load a field again after each value.
 */
final class PerValueReader {

  private final PrimitiveType parquetType;
  private final TypeInfo hiveType;
  private final TimestampConversionOptions conversionOptions;
  private ParquetDataColumnReader valueReader;

  PerValueReader(PrimitiveType parquetType, TypeInfo hiveType, TimestampConversionOptions conversionOptions) {
    this.parquetType = parquetType;
    this.hiveType = hiveType;
    this.conversionOptions = conversionOptions;
  }

  /** The values that {@link #readValues} reads next. */
  void setSource(ValuesReader source) throws IOException {
    valueReader = ParquetDataColumnReaderFactory.getDataColumnReaderByType(parquetType, hiveType, source,
        conversionOptions.skipTimestampConversion(), conversionOptions.writerTimezone(),
        conversionOptions.legacyConversionEnabled());
  }

  /** Reads one value into each non-NULL row of {@code [offset, offset + total)}. */
  void readValues(int total, int offset, ColumnVector column) {
    switch (((PrimitiveTypeInfo) hiveType).getPrimitiveCategory()) {
      case INT -> readIntegers(total, offset, (LongColumnVector) column);
      case BYTE -> readTinyInts(total, offset, (LongColumnVector) column);
      case SHORT -> readSmallInts(total, offset, (LongColumnVector) column);
      case DATE -> readDates(total, offset, (DateColumnVector) column);
      case INTERVAL_YEAR_MONTH, LONG -> readLongs(total, offset, (LongColumnVector) column);
      case BOOLEAN -> readBooleans(total, offset, (LongColumnVector) column);
      case DOUBLE -> readDoubles(total, offset, (DoubleColumnVector) column);
      case FLOAT -> readFloats(total, offset, (DoubleColumnVector) column);
      case BINARY -> readBinaries(total, offset, (BytesColumnVector) column);
      case STRING -> readStrings(total, offset, (BytesColumnVector) column);
      case VARCHAR -> readVarchars(total, offset, (BytesColumnVector) column);
      case CHAR -> readChars(total, offset, (BytesColumnVector) column);
      case DECIMAL -> {
        if (column instanceof Decimal64ColumnVector decimal64) {
          readDecimal64s(total, offset, decimal64);
        } else {
          readDecimals(total, offset, (DecimalColumnVector) column);
        }
      }
      case TIMESTAMP -> readTimestamps(total, offset, (TimestampColumnVector) column);
      default -> throw new UnsupportedOperationException("Unsupported type: " + parquetType);
    }
  }

  private void readIntegers(int total, int offset, LongColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    long[] v = c.vector;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        v[i] = valueReader.readInteger();
        if (!valueReader.isValid()) {
          c.clearValue(i);
        }
      }
    }
  }

  private void readSmallInts(int total, int offset, LongColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    long[] v = c.vector;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        v[i] = valueReader.readSmallInt();
        if (!valueReader.isValid()) {
          c.clearValue(i);
        }
      }
    }
  }

  private void readTinyInts(int total, int offset, LongColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    long[] v = c.vector;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        v[i] = valueReader.readTinyInt();
        if (!valueReader.isValid()) {
          c.clearValue(i);
        }
      }
    }
  }

  private void readDoubles(int total, int offset, DoubleColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    double[] v = c.vector;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        v[i] = valueReader.readDouble();
        if (!valueReader.isValid()) {
          c.clearValue(i);
        }
      }
    }
  }

  private void readBooleans(int total, int offset, LongColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    long[] v = c.vector;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        v[i] = valueReader.readBoolean() ? 1 : 0;
      }
    }
  }

  private void readLongs(int total, int offset, LongColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    long[] v = c.vector;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        v[i] = valueReader.readLong();
        if (!valueReader.isValid()) {
          c.clearValue(i);
        }
      }
    }
  }

  private void readFloats(int total, int offset, DoubleColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    double[] v = c.vector;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        v[i] = valueReader.readFloat();
        if (!valueReader.isValid()) {
          c.clearValue(i);
        }
      }
    }
  }

  private void readDecimals(int total, int offset, DecimalColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        byte[] decimal = valueReader.readDecimal();
        if (valueReader.isValid()) {
          c.vector[i].set(decimal, c.scale);
        } else {
          c.clearValue(i);
        }
      }
    }
  }

  private void readStrings(int total, int offset, BytesColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        c.setVal(i, valueReader.readString());
      }
    }
  }

  private void readChars(int total, int offset, BytesColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        c.setVal(i, valueReader.readChar());
      }
    }
  }

  private void readVarchars(int total, int offset, BytesColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        c.setVal(i, valueReader.readVarchar());
      }
    }
  }

  private void readBinaries(int total, int offset, BytesColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        c.setVal(i, valueReader.readBytes());
      }
    }
  }

  private void readDates(int total, int offset, DateColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    long[] v = c.vector;
    boolean skipProlepticConversion = conversionOptions.skipProlepticConversion();
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        v[i] = skipProlepticConversion
            ? valueReader.readLong()
            : CalendarUtils.convertDateToProleptic((int) valueReader.readLong());
        if (!valueReader.isValid()) {
          c.clearValue(i);
        }
      }
    }
  }

  private void readTimestamps(int total, int offset, TimestampColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        switch (parquetType.getPrimitiveTypeName()) {
          case INT96:
          case INT64:
            c.set(i, valueReader.readTimestamp().toSqlTimestamp());
            break;
          default:
            throw new UnsupportedOperationException("Unsupported type for timestamp: " + parquetType);
        }
      }
    }
  }

  /** Decimal64 vectors, for columns the vectorizer tagged DECIMAL_64 (precision <= 18). */
  private void readDecimal64s(int total, int offset, Decimal64ColumnVector c) {
    ParquetDataColumnReader valueReader = this.valueReader;
    boolean[] isNull = c.isNull;
    boolean unscaled = valueReader.isFastDecimal64();
    short parquetScale = (short) parquetDecimalType(parquetType, hiveType).getScale();
    for (int i = offset; i < offset + total; i++) {
      if (!isNull[i]) {
        if (unscaled) {
          c.vector[i] = valueReader.readDecimal64();
        } else {
          byte[] decimal = valueReader.readDecimal();
          if (valueReader.isValid()) {
            // NULLs the row if the value doesn't fit the Hive precision and scale
            c.set(i, decimal, parquetScale);
          }
        }
        if (!valueReader.isValid() || isNull[i]) {
          c.clearValue(i);
        }
      }
    }
  }

  /** The decimal type of the file: its logical type, or the Hive type for a column stored without one. */
  static DecimalTypeInfo parquetDecimalType(PrimitiveType parquetType, TypeInfo hiveType) {
    return parquetType.getLogicalTypeAnnotation() instanceof DecimalLogicalTypeAnnotation decimal
        ? TypeInfoFactory.getDecimalTypeInfo(decimal.getPrecision(), decimal.getScale())
        : (DecimalTypeInfo) hiveType;
  }
}
