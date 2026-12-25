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

import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.Decimal64ColumnVector;
import org.apache.hadoop.hive.ql.io.parquet.convert.ETypeConverter;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetRowGroupDecoder.TimestampConversionOptions;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector.PrimitiveCategory;
import org.apache.hadoop.hive.serde2.typeinfo.BaseCharTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.TimeZone;

/**
 * Picks the updater that reads the PLAIN pages of a column in bulk, from the Parquet type, the Hive type and the class
 * of the vector.
 *
 * <p>A pairing has an updater if its values are read as they are, after a range check, or through a conversion done in
 * arithmetic. The PLAIN pages of the others are read by {@link PerValueReader} (IYM is INTERVAL_YEAR_MONTH):
 *
 * <pre>{@code
 *   Parquet column                         Hive type                       PLAIN pages
 *   INT32, signed, not a decimal           INT, BIGINT, IYM, DATE          bulk: LongUpdater; DATE: DateUpdater
 *   INT64, signed, not a decimal           BIGINT, IYM                     bulk: LongUpdater
 *   BOOLEAN                                BOOLEAN                         bulk: LongUpdater
 *   FLOAT                                  FLOAT, DOUBLE                   bulk: DoubleUpdater (DOUBLE: widened)
 *   DOUBLE                                 DOUBLE                          bulk: DoubleUpdater
 *   BINARY, not a decimal                  STRING, CHAR, VARCHAR, BINARY   bulk: BinaryUpdater (UTF8 truncates)
 *   INT32, signed, not a decimal           TINYINT, SMALLINT               bulk: RangeCheckedUpdater
 *   INT64, signed, not a decimal           TINYINT, SMALLINT, INT          bulk: RangeCheckedUpdater
 *   INT32 or INT64 decimal, or FIXED_LEN_  decimal64 vector                bulk: RangeCheckedUpdater
 *     BYTE_ARRAY of <= 18 digits; at the
 *     Hive scale
 *   INT64 TIMESTAMP (MILLIS, MICROS,       TIMESTAMP                       bulk: Int64TimestampUpdater (zone offset)
 *     NANOS)
 *   INT96                                  TIMESTAMP                       bulk: Int96TimestampUpdater (zone offset;
 *                                                                            outside 1582..9999 per value)
 *
 *   unsigned INT32 / INT64                 any                             per value: unsigned range check
 *   DOUBLE                                 FLOAT, integer types            per value: range check
 *   other decimals                         DECIMAL                         per value: HiveDecimal, rescale
 *   INT96 with legacy conversion into a    TIMESTAMP                       per value: java.util zone rules
 *     zone other than UTC
 *   any other pairing                      -                               per value: conversion
 * }</pre>
 */
final class ParquetVectorUpdaterFactory {

  private ParquetVectorUpdaterFactory() {
  }

  /** The updater of the pairing, or null if its PLAIN pages are read per value. */
  static ParquetVectorUpdater create(PrimitiveType parquetType, TypeInfo hiveType,
      TimestampConversionOptions conversionOptions, ColumnVector column) {
    if (column instanceof Decimal64ColumnVector) {
      DecimalTypeInfo hiveDecimalType = (DecimalTypeInfo) hiveType;
      long absMax = HiveDecimalWritable.getDecimal64AbsMax(hiveDecimalType.getPrecision());
      return isDecimal64(parquetType, hiveDecimalType)
          ? new ParquetVectorUpdaters.RangeCheckedUpdater(parquetType, -absMax, absMax)
          : null;
    }
    PrimitiveCategory category = ((PrimitiveTypeInfo) hiveType).getPrimitiveCategory();
    PrimitiveTypeName physicalType = parquetType.getPrimitiveTypeName();
    return switch (category) {
      case BYTE -> isSignedInteger(parquetType)
          ? new ParquetVectorUpdaters.RangeCheckedUpdater(parquetType, Byte.MIN_VALUE, Byte.MAX_VALUE)
          : null;
      case SHORT -> isSignedInteger(parquetType)
          ? new ParquetVectorUpdaters.RangeCheckedUpdater(parquetType, Short.MIN_VALUE, Short.MAX_VALUE)
          : null;
      case INT -> isSignedInteger(parquetType) ? intUpdater(parquetType) : null;
      case LONG, INTERVAL_YEAR_MONTH -> isSignedInteger(parquetType)
          ? new ParquetVectorUpdaters.LongUpdater(physicalType)
          : null;
      case DATE -> isSignedInteger(parquetType) && physicalType == PrimitiveTypeName.INT32
          ? new ParquetVectorUpdaters.DateUpdater(conversionOptions.skipProlepticConversion())
          : null;
      case BOOLEAN -> physicalType == PrimitiveTypeName.BOOLEAN
          ? new ParquetVectorUpdaters.LongUpdater(physicalType)
          : null;
      case FLOAT -> physicalType == PrimitiveTypeName.FLOAT
          ? new ParquetVectorUpdaters.DoubleUpdater(physicalType)
          : null;
      case DOUBLE -> physicalType == PrimitiveTypeName.FLOAT || physicalType == PrimitiveTypeName.DOUBLE
          ? new ParquetVectorUpdaters.DoubleUpdater(physicalType)
          : null;
      case STRING, CHAR, VARCHAR, BINARY -> physicalType == PrimitiveTypeName.BINARY && !isDecimal(parquetType)
          ? new ParquetVectorUpdaters.BinaryUpdater(maxLength(parquetType, hiveType))
          : null;
      case TIMESTAMP -> timestampUpdater(parquetType, conversionOptions);
      default -> null;
    };
  }

  private static ParquetVectorUpdater intUpdater(PrimitiveType parquetType) {
    return parquetType.getPrimitiveTypeName() == PrimitiveTypeName.INT32
        ? new ParquetVectorUpdaters.LongUpdater(PrimitiveTypeName.INT32)
        : new ParquetVectorUpdaters.RangeCheckedUpdater(parquetType, Integer.MIN_VALUE, Integer.MAX_VALUE);
  }

  /**
   * The updater of an INT64 or INT96 timestamp, or null if it is converted per value: INT96 whose legacy conversion
   * shifts into a zone other than UTC goes through java.util calendars.
   */
  static ParquetVectorUpdaters.TimestampUpdater timestampUpdater(PrimitiveType parquetType,
      TimestampConversionOptions conversionOptions) {
    return switch (parquetType.getPrimitiveTypeName()) {
      case INT64 -> parquetType.getLogicalTypeAnnotation() instanceof TimestampLogicalTypeAnnotation timestamp
          ? new ParquetVectorUpdaters.Int64TimestampUpdater(timestamp)
          : null;
      case INT96 -> {
        // The zone ParquetDataColumnReaderFactory converts INT96 into.
        ZoneId zone = conversionOptions.skipTimestampConversion() ? ZoneOffset.UTC
            : Objects.requireNonNullElse(conversionOptions.writerTimezone(), TimeZone.getDefault().toZoneId());
        boolean legacy = conversionOptions.legacyConversionEnabled();
        yield legacy && !zone.normalized().equals(ZoneOffset.UTC)
            ? null
            : new ParquetVectorUpdaters.Int96TimestampUpdater(zone, legacy);
      }
      default -> null;
    };
  }

  private static boolean isDecimal(PrimitiveType parquetType) {
    return parquetType.getLogicalTypeAnnotation() instanceof DecimalLogicalTypeAnnotation;
  }

  /** Whether the column is an INT32 or INT64 of signed integers, rather than unsigned ones or unscaled decimals. */
  private static boolean isSignedInteger(PrimitiveType parquetType) {
    return (parquetType.getPrimitiveTypeName() == PrimitiveTypeName.INT32
        || parquetType.getPrimitiveTypeName() == PrimitiveTypeName.INT64)
        && !isDecimal(parquetType) && !ETypeConverter.isUnsignedInteger(parquetType);
  }

  /** The length of a CHAR or VARCHAR read from a UTF8 column; -1 for any other, which is never truncated. */
  private static int maxLength(PrimitiveType parquetType, TypeInfo hiveType) {
    return parquetType.getLogicalTypeAnnotation() instanceof StringLogicalTypeAnnotation
        && hiveType instanceof BaseCharTypeInfo charType ? charType.getLength() : -1;
  }

  /**
   * A decimal stored at the Hive scale, as INT32, INT64 or a FIXED_LEN_BYTE_ARRAY of at most 18 digits, whose unscaled
   * value is the decimal64 value.
   */
  private static boolean isDecimal64(PrimitiveType parquetType, DecimalTypeInfo hiveDecimalType) {
    if (!(parquetType.getLogicalTypeAnnotation() instanceof DecimalLogicalTypeAnnotation decimal)
        || decimal.getScale() != hiveDecimalType.getScale()) {
      return false;
    }
    return switch (parquetType.getPrimitiveTypeName()) {
      case INT32, INT64 -> true;
      case FIXED_LEN_BYTE_ARRAY -> HiveDecimalWritable.isPrecisionDecimal64(decimal.getPrecision());
      default -> false;
    };
  }
}
